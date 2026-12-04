"""Cross-transaction status evidence at scheduled voucher admission."""

import asyncio
from datetime import timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError

from altegio_bot.campaigns.easyweek_voucher_followup import callbacks, pending_statuses, scheduled_dispatch
from altegio_bot.models.models import EasyWeekVoucherFollowupCallback as Callback
from altegio_bot.models.models import EasyWeekVoucherFollowupSend as Send
from altegio_bot.models.models import EasyWeekVoucherProductionDeliveryFailure as Failure
from altegio_bot.models.models import WhatsAppEvent
from altegio_bot.tests.easyweek_voucher_followup_fixtures import NOW, person
from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import CountingSender, accepted
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize, authorize_next_voucher, reports
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_easyweek_scheduled_status_backlog import payload
from altegio_bot.tests.test_easyweek_voucher_followup_send import _MutatingHistoryReader, _ready, _run
from altegio_bot.tests.test_whatsapp_consent_ledger import CaptureProvider, _ingest, _process
from altegio_bot.workers.whatsapp_inbox_worker import apply_delivery_statuses


async def enqueue(
    sessions, monkeypatch, message_id, kind, *, signed=True, title=None, error_code=131026, event_at=NOW, recipient=None
):
    data = payload(message_id, kind, recipient=recipient)
    status = data["entry"][0]["changes"][0]["value"]["statuses"][0]
    if title is not None:
        status["errors"][0]["title"] = title
    if kind == "failed":
        status["errors"][0]["code"] = error_code
    status["timestamp"] = str(int(event_at.timestamp())) if event_at is not None else "unknown"
    response = await _ingest(sessions, data, signed=signed, monkeypatch=monkeypatch)
    assert response.status_code == 200 and not response.json()["ignored"]
    return response.json()["id"]


@pytest.mark.parametrize(
    ("publish_before_claim", "foreign", "has_failure", "manual"),
    [
        (False, False, True, False),
        (True, False, True, False),
        (False, True, True, False),
        (False, False, False, False),
        (False, False, True, True),
    ],
)
async def test_unpublished_message_id_at_final_claim(
    session_maker, monkeypatch, publish_before_claim, foreign, has_failure, manual
):
    if manual:
        batch, reader = await _ready(session_maker, slots=[{"state": "delivered"}])
        previous_sender = CountingSender()
        run_previous = _run(session_maker, batch_id=batch, sender=previous_sender, reader=reader)
    else:
        _, first, previous_sender = await authorize(session_maker)
        run_previous = scheduled_dispatch.run_due_once(session_maker, transports=first, now=lambda: NOW)
    message_id = "wamid.previous.voucher"
    previous_sender.answers = [accepted(message_id)]
    admitted, release_response = asyncio.Event(), asyncio.Event()
    send = previous_sender.send_voucher_template

    async def hold_response(**kwargs):
        result = await send(**kwargs)
        admitted.set()
        await release_response.wait()
        return result

    monkeypatch.setattr(previous_sender, "send_voucher_template", hold_response)
    async with asyncio.timeout(20), asyncio.TaskGroup() as tasks:
        previous = tasks.create_task(run_previous)
        await admitted.wait()
        event_id = await enqueue(session_maker, monkeypatch, message_id, "failed") if has_failure else None
        next_batch, second, next_sender = await authorize_next_voucher(
            session_maker, slots=[{"state": "delivered", "index": 2}] if foreign else None
        )
        if foreign:
            second.reader_obj.people = {1: 2}
        next_sender.answers = [accepted("wamid.independent.voucher")]

        async def publish():
            release_response.set()
            assert await previous
            async with session_maker() as db:
                assert await db.scalar(select(Send.id).where(Send.provider_message_id == message_id))
                if has_failure:
                    assert (await db.get(WhatsAppEvent, event_id)).status != "processed"

        if publish_before_claim:
            second.reader_obj = _MutatingHistoryReader(batch_id=next_batch, during=publish)
        else:
            # The ID may become known after the SELECT of related IDs and
            # before the pending-event query for the locked claim.
            lock = pending_statuses.lock_status_ids

            async def publish_after_collection(session, ids):
                assert message_id not in ids
                await publish()
                await lock(session, ids)

            monkeypatch.setattr(pending_statuses, "lock_status_ids", publish_after_collection)
        try:
            assert await scheduled_dispatch.run_due_once(session_maker, transports=second, now=lambda: NOW)
        finally:
            release_response.set()
        assert next_sender.count == int(foreign)
    if foreign:
        return
    assert await reports(session_maker) == (
        ([] if manual else [("attempted", None)]) + [("waiting", pending_statuses.PENDING_STATUS)],
        [("accepted", 1)],
    )
    if not publish_before_claim:
        monkeypatch.setattr(pending_statuses, "lock_status_ids", lock)
    if has_failure:
        await _process(session_maker, CaptureProvider(), event_id)
    assert await scheduled_dispatch.run_due_once(
        session_maker, transports=second, now=lambda: NOW + timedelta(minutes=6)
    )
    assert next_sender.count == int(not has_failure)
    states, _ = await reports(session_maker)
    assert states[-1] == (("excluded", "followup_serious_delivery_failure") if has_failure else ("attempted", None))


@pytest.mark.parametrize(
    ("signatures", "foreign"),
    [((False, True, True), False), ((True, False), False), ((False,), False), ((False, True), True)],
)
async def test_repeated_primary_failure_preserves_verified_evidence(session_maker, monkeypatch, signatures, foreign):
    batch, carrier, sender = await authorize(session_maker)
    ids = []
    for n, signed in enumerate(signatures):
        event_id = await enqueue(
            session_maker,
            monkeypatch,
            f"wamid.b{batch}s1",
            "failed",
            signed=signed,
            title=f"notice {n}",
            recipient=person(2)["phone"] if foreign else None,
        )
        ids.append(event_id)
        await _process(session_maker, CaptureProvider(), event_id)
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    holds = True in signatures and not foreign
    assert sender.count == int(not holds)
    async with session_maker() as db:
        fact = (await db.scalars(select(Failure))).one()
        if True in signatures:
            assert fact.authenticity == "signature_verified" and fact.whatsapp_event_id == ids[signatures.index(True)]
            if not signatures[0]:
                assert fact.evidence["previous_unverified_event_id"] == ids[0]
        else:
            assert fact.authenticity == "unverified"
    if holds:
        assert await reports(session_maker) == ([("waiting", "followup_delivery_failure_uncertain")], [])


@pytest.mark.parametrize(
    ("phase", "first_kind", "failed_after_seconds"),
    [
        ("owned", "read", 1),
        ("owned", "failed", 1),
        ("early", "read", 1),
        ("early", "failed", 1),
        ("late", "read", 1),
        ("late", "failed", 1),
        ("owned", "read", -1),
        ("owned", "failed", -1),
        ("owned", "read", None),
        ("owned", "failed", None),
    ],
)
async def test_signed_failure_and_read_use_proven_event_order(
    session_maker, monkeypatch, phase, first_kind, failed_after_seconds
):
    _, carrier, sender = await authorize(session_maker)
    message_id = "wamid.proven.order"
    clock = [NOW]
    monkeypatch.setattr(callbacks, "utcnow", lambda: clock[0])
    send = sender.send_voucher_template
    sender.answers = [accepted(message_id)]
    events = {}

    async def process_events():
        for kind in [first_kind, "read" if first_kind == "failed" else "failed"]:
            instant = NOW
            if kind == "failed":
                instant = None if failed_after_seconds is None else NOW + timedelta(seconds=failed_after_seconds)
            event_id = await enqueue(
                session_maker,
                monkeypatch,
                message_id,
                kind,
                event_at=instant,
                error_code=131000,
            )
            async with session_maker.begin() as db:
                (await db.get(WhatsAppEvent, event_id)).received_at = clock[0]
            await _process(session_maker, CaptureProvider(), event_id)
            events[kind] = event_id

    async def respond(**kwargs):
        result = await send(**kwargs)
        clock[0] += timedelta(hours=1) if phase == "late" else timedelta(seconds=2)
        if phase != "owned":
            await process_events()
        return result

    monkeypatch.setattr(sender, "send_voucher_template", respond)
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: clock[0])
    if phase == "owned":
        await process_events()
    for event_id in events.values():
        await apply_delivery_statuses(session_maker, event_id=event_id)
    _, second, next_sender = await authorize_next_voucher(session_maker)
    assert await scheduled_dispatch.run_due_once(session_maker, transports=second, now=lambda: clock[0])
    earlier_failure = failed_after_seconds == -1
    assert next_sender.count == int(earlier_failure)
    states, sends = await reports(session_maker)
    assert states[1] == (("attempted", None) if earlier_failure else ("waiting", "followup_delivery_failure_uncertain"))
    assert sends[0] == ("read", 1)
    async with session_maker() as db:
        saved = (await db.scalars(select(Send).where(Send.provider_message_id == message_id))).one()
        facts = (await db.scalars(select(Callback))).all()
        failed = next(f for f in facts if f.kind == "failed")
        assert len(facts) == 2 and saved.contradiction_count == int(not earlier_failure) and saved.reason_code is None
        assert failed.whatsapp_event_id == events["failed"]
        assert failed.route_proven == earlier_failure
        assert saved.failed_at == (NOW - timedelta(seconds=1) if earlier_failure else None)
        if earlier_failure:
            assert failed.match_state == "confirmed" and failed.reason_code is None
        else:
            assert failed.match_state == "conflicting"
            assert failed.reason_code == (
                callbacks.CONFLICT_AFTER_SUCCESS if failed_after_seconds else "failed_and_success_order_unknown"
            )


async def test_recovered_unanswered_handoff_orders_late_id_without_holding_next_voucher_forever(
    session_maker, monkeypatch
):
    _, first, sender = await authorize(session_maker)
    admitted, release = asyncio.Event(), asyncio.Event()
    post = sender.send_voucher_template

    async def hold_post(**kwargs):
        answer = await post(**kwargs)
        admitted.set()
        await release.wait()
        return answer

    monkeypatch.setattr(sender, "send_voucher_template", hold_post)
    clock = [NOW]
    async with asyncio.timeout(20), asyncio.TaskGroup() as tasks:
        worker = tasks.create_task(
            scheduled_dispatch.run_due_once(session_maker, transports=first, now=lambda: clock[0])
        )
        await admitted.wait()
        clock[0] += timedelta(hours=1)
        await scheduled_dispatch.recover_stale_claims(session_maker, now=clock[0])
        _, second, next_sender = await authorize_next_voucher(session_maker)
        next_sender.answers = [accepted("wamid.independent.voucher")]
        lock = pending_statuses.lock_status_ids

        async def verify_claim_boundary(session, ids):
            # The previous handoff can still publish its ID even after recovery.
            # Obtaining the row at this point would let publication pass the old
            # ID set during the final claim and make queued evidence invisible.
            with pytest.raises(DBAPIError) as caught:
                async with session_maker.begin() as other:
                    await other.scalar(select(Send).where(Send.status == "unknown").with_for_update(nowait=True))
            assert caught.value.orig.sqlstate == "55P03"
            await lock(session, ids)

        monkeypatch.setattr(pending_statuses, "lock_status_ids", verify_claim_boundary)
        try:
            assert await scheduled_dispatch.run_due_once(session_maker, transports=second, now=lambda: clock[0])
            assert next_sender.count == 1
        finally:
            release.set()
        assert await worker
    assert await reports(session_maker) == (
        [("attempted", None), ("attempted", None)],
        [("accepted", 1), ("accepted", 1)],
    )


@pytest.mark.parametrize(
    ("failed_offset", "foreign_read", "hold"),
    [(1, False, True), (0, False, True), (None, False, True), (-1, False, False), (1, True, False)],
)
async def test_admission_reads_existing_callback_history_without_replaying_it(
    session_maker, monkeypatch, failed_offset, foreign_read, hold
):
    _, first, sender = await authorize(session_maker)
    message_id = "wamid.historical.followup"
    sender.answers = [accepted(message_id)]
    assert await scheduled_dispatch.run_due_once(session_maker, transports=first, now=lambda: NOW)
    failed_id = await enqueue(
        session_maker,
        monkeypatch,
        message_id,
        "failed",
        error_code=131000,
        event_at=None if failed_offset is None else NOW + timedelta(seconds=failed_offset),
    )
    await _process(session_maker, CaptureProvider(), failed_id)
    read_id = await enqueue(
        session_maker, monkeypatch, message_id, "read", recipient=person(2)["phone"] if foreign_read else None
    )
    await _process(session_maker, CaptureProvider(), read_id)
    async with session_maker.begin() as db:
        # Before event-order reconciliation, processing failed before read left
        # the first callback confirmed and its reason on the outgoing row.
        failed = (await db.scalars(select(Callback).where(Callback.kind == "failed"))).one()
        failed.route_proven = True
        failed.match_state = "confirmed"
        failed.reason_code = None
        row = await db.get(Send, failed.send_id)
        row.failed_at = failed.event_at or failed.observed_at
        row.reason_code = callbacks.CALLBACK_FAILED_REASON
        row.contradiction_count = 0
        assert row.status == ("failed" if foreign_read else "read")
    _, second, next_sender = await authorize_next_voucher(session_maker)
    next_sender.answers = [accepted("wamid.next.historical")]
    assert await scheduled_dispatch.run_due_once(session_maker, transports=second, now=lambda: NOW)
    assert next_sender.count == int(not hold)
    if hold:
        assert await scheduled_dispatch.run_due_once(
            session_maker, transports=second, now=lambda: NOW + timedelta(minutes=6)
        )
    states, sends = await reports(session_maker)
    assert next_sender.count == int(not hold)
    assert states[-1] == (("waiting", "followup_delivery_failure_uncertain") if hold else ("attempted", None))
    assert len(sends) == 1 + int(not hold)
    async with session_maker() as db:
        old_failure = (await db.scalars(select(Callback).where(Callback.kind == "failed"))).one()
        assert old_failure.match_state == "confirmed" and old_failure.whatsapp_event_id == failed_id
        old_send = await db.get(Send, old_failure.send_id)
        assert old_send.reason_code == callbacks.CALLBACK_FAILED_REASON and old_send.contradiction_count == 0
