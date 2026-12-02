"""Recovery and HTTP admission share a single spent attempt, including late replies."""

import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta

import pytest
from sqlalchemy import event, select
from sqlalchemy.engine import Engine
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from altegio_bot.campaigns.easyweek_voucher_followup import callbacks, send_ledger
from altegio_bot.campaigns.easyweek_voucher_followup import scheduled_dispatch as scheduler
from altegio_bot.models.models import EasyWeekVoucherFollowupCallback as Callback
from altegio_bot.models.models import EasyWeekVoucherFollowupSend as Send
from altegio_bot.models.models import WhatsAppEvent
from altegio_bot.settings import settings
from altegio_bot.tests.easyweek_voucher_followup_fixtures import ATTEMPTED_AT, NOW, PHONE_NUMBER_ID
from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
    CountingSender,
    accepted,
    person_phone,
    status_payload,
)
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize, authorize_next_voucher, reports
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_easyweek_scheduled_status_backlog import payload as webhook
from altegio_bot.tests.test_whatsapp_consent_ledger import CaptureProvider, _ingest, _process
from altegio_bot.workers import whatsapp_inbox_worker as inbox


@pytest.mark.parametrize("failure_point", ["before_write", "after_commit"])
async def test_accepted_post_keeps_exact_id_after_one_database_failure(session_maker, monkeypatch, failure_point):
    _, carrier, sender = await authorize(session_maker)
    message_id = "wamid.followup.synthetic-first"
    sender.answers = [accepted(message_id)]
    post = sender.send_voucher_template
    monkeypatch.setattr(callbacks, "utcnow", lambda: NOW)

    async def post_with_early_failure(**kwargs):
        answer = await post(**kwargs)
        response = await _ingest(session_maker, webhook(message_id, "failed"), monkeypatch=monkeypatch)
        assert response.status_code == 200 and not response.json()["ignored"]
        await _process(session_maker, CaptureProvider(), response.json()["id"])
        return answer

    monkeypatch.setattr(sender, "send_voucher_template", post_with_early_failure)
    writes = []

    def watch_outcome(session, _context, _instances):
        if any(isinstance(row, Send) and row.provider_message_id == message_id for row in session.dirty):
            writes.append(session)
            if len(writes) == 1 and failure_point == "before_write":
                raise OperationalError(None, None, ConnectionResetError())

    def lose_ack(session):
        if writes and session is writes[0] and failure_point == "after_commit":
            raise OperationalError(None, None, ConnectionResetError())

    event.listen(Session, "before_flush", watch_outcome)
    event.listen(Session, "after_commit", lose_ack)
    try:
        assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    finally:
        event.remove(Session, "before_flush", watch_outcome)
        event.remove(Session, "after_commit", lose_ack)

    assert writes and sender.count == 1
    async with session_maker() as db:
        row = (await db.scalars(select(Send))).one()
        assert (row.provider_message_id, row.http_status, row.answered_at) == (message_id, 200, NOW)
        assert (row.status, row.attempt_count) == ("failed", 1)
        fact = (await db.scalars(select(Callback))).one()
        assert fact.send_id == row.id and fact.match_state == "confirmed"
    _, second, second_sender = await authorize_next_voucher(session_maker)
    assert await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(minutes=1))
    assert second_sender.count == 0
    assert (await reports(session_maker))[0][-1] == ("excluded", "followup_serious_delivery_failure")


async def test_recovery_while_opening_sender_prevents_post(session_maker):
    _, carrier, sender = await authorize(session_maker)
    entered, release = asyncio.Event(), asyncio.Event()
    clock = [NOW]

    @asynccontextmanager
    async def open_sender():
        entered.set()
        await release.wait()
        yield sender

    carrier.sender = open_sender
    async with asyncio.timeout(8), asyncio.TaskGroup() as tasks:
        worker = tasks.create_task(scheduler.run_due_once(session_maker, transports=carrier, now=lambda: clock[0]))
        await entered.wait()
        clock[0] += timedelta(minutes=11)
        await scheduler.recover_stale_claims(session_maker, now=clock[0])
        assert await reports(session_maker) == ([("attempted", None)], [("unknown", 1)])
        # A recovered row with no handoff has the same shape as a historical
        # unknown. Even a signed receipt on this route cannot supply its ID.
        async with session_maker.begin() as db:
            unowned = await callbacks.record_unmatched_followup_callback(
                db,
                status=status_payload(
                    provider_message_id="wamid.unowned", kind="read", recipient_phone=person_phone(1)
                ),
                kind="read",
                signature_verified=True,
                observed_at=clock[0],
            )
            assert not unowned.stored
        release.set()
    assert worker.result()
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: clock[0])
    assert sender.count == 0
    assert await reports(session_maker) == ([("attempted", None)], [("unknown", 1)])


@pytest.mark.parametrize("receipt", ["before_recovery", "before_response", "after_response", "lost_response"])
async def test_recovery_while_post_is_in_flight_keeps_one_attempt_and_its_exact_result(session_maker, receipt):
    _, carrier, _ = await authorize(session_maker)
    entered, release = asyncio.Event(), asyncio.Event()
    clock = [NOW]
    message_id = "wamid.followup.1"

    class HeldSender(CountingSender):
        async def send_voucher_template(self, **kwargs):
            answer = await super().send_voucher_template(**kwargs)
            entered.set()
            await release.wait()
            if receipt == "lost_response":
                raise TimeoutError
            return answer

    def payload(kind, phone):
        return status_payload(provider_message_id=message_id, kind=kind, recipient_phone=phone, event_at=clock[0])

    async def early_delivery():
        async with session_maker.begin() as db:
            return await callbacks.record_unmatched_followup_callback(
                db,
                status=payload("delivered", person_phone(1)),
                kind="delivered",
                signature_verified=True,
                observed_at=clock[0],
            )

    carrier.sender_obj = sender = HeldSender()
    async with asyncio.timeout(8), asyncio.TaskGroup() as tasks:
        worker = tasks.create_task(scheduler.run_due_once(session_maker, transports=carrier, now=lambda: clock[0]))
        await entered.wait()
        if receipt == "before_recovery":
            assert (await early_delivery()).stored
        clock[0] += timedelta(minutes=11)
        await scheduler.recover_stale_claims(session_maker, now=clock[0])
        assert await reports(session_maker) == ([("attempted", None)], [("unknown", 1)])
        if receipt == "before_response":
            async with session_maker.begin() as db:
                foreign = await callbacks.record_unmatched_followup_callback(
                    db,
                    status=payload("delivered", person_phone(2)),
                    kind="delivered",
                    signature_verified=True,
                    observed_at=clock[0],
                )
                assert not foreign.stored
                unsigned = await callbacks.record_unmatched_followup_callback(
                    db,
                    status=payload("delivered", person_phone(1)),
                    kind="delivered",
                    signature_verified=False,
                    observed_at=clock[0],
                )
                assert not unsigned.stored
            assert (await early_delivery()).stored
        release.set()
    assert worker.result()
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: clock[0])
    assert sender.count == 1

    async with session_maker.begin() as db:
        row = (await db.scalars(select(Send))).one()
        assert row.attempt_count == 1
        if receipt == "lost_response":
            assert row.status == "unknown" and row.provider_message_id is None
            return
        assert row.provider_message_id == message_id and row.http_status == 200
        if receipt == "after_response":
            assert row.status == "accepted"
        else:
            assert row.status == "delivered"
            matched = (await db.scalars(select(Callback))).one()
            assert matched.send_id == row.id and matched.match_state == "confirmed" and matched.route_proven
        later = await callbacks.record_followup_callback(
            db,
            status=payload("read", person_phone(1)),
            kind="read",
            signature_verified=True,
            observed_at=clock[0],
        )
        assert later.advanced and row.status == "read"
        send_id = row.id

    # Neither replaying an older provider answer nor another recovery may demote a signed receipt.
    assert (
        await send_ledger.record_send_outcome(
            session_maker,
            send_id=send_id,
            status="accepted",
            reason_code=None,
            provider_message_id=message_id,
            http_status=200,
            now=clock[0],
        )
        == "superseded"
    )
    await scheduler.recover_stale_claims(session_maker, now=clock[0])
    assert await reports(session_maker) == ([("attempted", None)], [("read", 1)])


@pytest.mark.parametrize(
    "boundary",
    ["open", "end", "send", "executor", "scheduler"],
)
async def test_admission_commit_finishes_before_final_clock_and_fences(session_maker, monkeypatch, boundary):
    _, carrier, sender = await authorize(session_maker)
    end = ATTEMPTED_AT + timedelta(days=30)
    clock = [end - timedelta(seconds=1)]
    commits = []
    admissions = set()

    def before_flush(session, _context, _instances):
        if any(
            isinstance(row, Send)
            and row.status == "claimed"
            and row.evidence.get(scheduler.send_ids.SCHEDULED_POST_ADMITTED)
            for row in session.dirty
        ):
            admissions.add(session)

    def after_commit(session):
        if session not in admissions:
            return
        commits.append(True)
        if boundary == "end":
            clock[0] = end
        elif boundary != "open":
            monkeypatch.setattr(settings, f"easyweek_voucher_followup_{boundary}_enabled", False)

    @asynccontextmanager
    async def open_sender():
        # Change the gate exactly when the admission commits. The result may
        # also commit while the sender is still open.
        event.listen(Session, "before_flush", before_flush)
        event.listen(Session, "after_commit", after_commit)
        try:
            yield sender
        finally:
            event.remove(Session, "before_flush", before_flush)
            event.remove(Session, "after_commit", after_commit)

    carrier.sender = open_sender
    assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: clock[0])
    assert commits == [True]
    assert sender.count == int(boundary == "open")
    async with session_maker() as db:
        send = (await db.scalars(select(Send))).one()
        assert send.attempt_count == 1
        if boundary == "open":
            assert send.status == "accepted"
        else:
            assert send.status == "unknown"
            assert send.reason_code == (
                "followup_expired_before_post" if boundary == "end" else "followup_send_disabled"
            )


@pytest.mark.parametrize("swept", [True, False])
async def test_abandoned_handoff_has_bounded_receipt_admission_but_an_exact_late_answer_can_bind(
    session_maker, monkeypatch, swept
):
    _, carrier, _ = await authorize(session_maker)
    entered, release = asyncio.Event(), asyncio.Event()
    clock = [NOW]
    monkeypatch.setattr(callbacks, "utcnow", lambda: clock[0])
    foreign = "98765"
    monkeypatch.setattr(settings, "whatsapp_allowed_phone_number_ids", f"{PHONE_NUMBER_ID},{foreign}")
    message_id = "wamid.followup.1"

    class HeldSender(CountingSender):
        async def send_voucher_template(self, **kwargs):
            result = await super().send_voucher_template(**kwargs)
            entered.set()
            await release.wait()
            return result

    async def journal(data, signed=True, ignored=False, skew=timedelta()):
        clock[0] += timedelta(seconds=1)
        data["entry"][0]["changes"][0]["value"]["statuses"][0]["timestamp"] = str(int((clock[0] + skew).timestamp()))
        response = await _ingest(session_maker, data, signed=signed, monkeypatch=monkeypatch)
        assert response.status_code == 200 and response.json()["ignored"] == ignored
        event_id = response.json()["id"]
        # The synthetic executor clock also timestamps receipt of the webhook.
        async with session_maker.begin() as db:
            event_row = await db.get(WhatsAppEvent, event_id)
            event_row.received_at = clock[0]
        if not ignored:
            await _process(session_maker, CaptureProvider(), event_id)
        return event_id

    carrier.sender_obj = sender = HeldSender()
    async with asyncio.timeout(15), asyncio.TaskGroup() as tasks:
        worker = tasks.create_task(scheduler.run_due_once(session_maker, transports=carrier, now=lambda: clock[0]))
        await entered.wait()
        clock[0] += timedelta(days=1)
        if swept:
            await scheduler.recover_stale_claims(session_maker, now=clock[0])
        await journal(webhook("wamid.some.other.message", "read"))
        await journal(webhook(message_id, "read", recipient=person_phone(2)))
        await journal(webhook(message_id, "read", phone=foreign))
        await journal(webhook(message_id, "read"), signed=False)
        monkeypatch.setattr(settings, "whatsapp_allowed_phone_number_ids", foreign)
        await journal(webhook(message_id, "read"), ignored=True)
        monkeypatch.setattr(settings, "whatsapp_allowed_phone_number_ids", PHONE_NUMBER_ID)
        valid_id = await journal(webhook(message_id, "delivered"))
        # Six minutes ahead of receipt is outside the five-minute tolerance.
        # Time in the queue must never change that verdict or the fact key.
        monkeypatch.setattr(inbox, "utcnow", lambda: clock[0] + timedelta(hours=1))
        failure_id = await journal(webhook(message_id, "failed"), skew=timedelta(minutes=6))
        async with session_maker() as db:
            assert (await db.scalars(select(Callback))).all() == []
            send = (await db.scalars(select(Send))).one()
            assert send.status == ("unknown" if swept else "claimed") and send.provider_message_id is None

        # Simulate a transient journal outage after the real POST has replied.
        def fail_journal_read(_conn, _cursor, statement, *_args):
            if "wa_status_id_keys_v1(payload) && ARRAY[md5(" in statement:
                raise ConnectionRefusedError

        if swept:
            event.listen(Engine, "before_cursor_execute", fail_journal_read)
        try:
            release.set()
            await worker
        finally:
            if swept:
                event.remove(Engine, "before_cursor_execute", fail_journal_read)
    assert worker.result() and sender.count == 1
    if swept:
        async with session_maker() as db:
            saved = (await db.scalars(select(Send))).one()
            assert saved.status == "accepted" and saved.provider_message_id == message_id
        await scheduler.recover_stale_claims(session_maker, now=clock[0])
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: clock[0])
    assert await reports(session_maker) == ([("attempted", None)], [("delivered", 1)])
    async with session_maker() as db:
        fact, failure = (await db.scalars(select(Callback).order_by(Callback.id))).all()
        assert fact.provider_message_id == message_id and fact.whatsapp_event_id == valid_id
        assert fact.match_state == "confirmed" and fact.route_proven
        assert failure.whatsapp_event_id == failure_id and failure.event_at is None
    # Both the normal inbox transaction and the direct event handler must
    # recognise the journal's fact even if the worker runs an hour later.
    if swept:
        assert await inbox.apply_delivery_statuses(session_maker, event_id=failure_id) is None
    else:
        async with session_maker.begin() as db:
            await inbox.handle_event(db, await db.get(WhatsAppEvent, failure_id), CaptureProvider())
    async with session_maker() as db:
        saved = (await db.scalars(select(Send))).one()
        assert saved.status == "delivered" and saved.contradiction_count == 1
        assert len((await db.scalars(select(Callback))).all()) == 2
