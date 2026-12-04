"""The next authorized voucher must see the exact preceding follow-up's failure."""

import asyncio
from datetime import timedelta

import pytest
from sqlalchemy import event, select
from sqlalchemy.engine import Engine

from altegio_bot.campaigns.easyweek_voucher_followup import callbacks, scheduled_dispatch
from altegio_bot.campaigns.easyweek_voucher_followup.scheduled_failures import (
    FAILURE_EVIDENCE_UNCERTAIN,
    SERIOUS_DELIVERY_FAILURE,
    scheduled_failure_blocker,
)
from altegio_bot.campaigns.easyweek_voucher_followup.send_identity import SCHEDULED_RECEIPT_RECHECK
from altegio_bot.models.models import EasyWeekVoucherFollowupCallback as Callback
from altegio_bot.models.models import EasyWeekVoucherFollowupSend as Send
from altegio_bot.models.models import WhatsAppEvent
from altegio_bot.settings import settings
from altegio_bot.tests.easyweek_voucher_followup_fixtures import COMPANY_ID, NOW, PHONE_NUMBER_ID, person
from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import accepted
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize, authorize_next_voucher, reports
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_easyweek_scheduled_status_backlog import payload
from altegio_bot.tests.test_easyweek_voucher_followup_send import _MutatingHistoryReader
from altegio_bot.tests.test_whatsapp_consent_ledger import CaptureProvider, _ingest, _process


async def receive_status(
    sessions, message_id, received_at, monkeypatch, *, kind="failed", missing=None, foreign_recipient=False
):
    data = payload(message_id, kind)
    value = data["entry"][0]["changes"][0]["value"]
    status = value["statuses"][0]
    status["timestamp"] = str(int(received_at.timestamp()))
    if missing == "sender":
        del value["metadata"]["phone_number_id"]
    if missing == "recipient":
        del status["recipient_id"]
    if foreign_recipient:
        status["recipient_id"] = person(2)["phone"][1:]
    response = await _ingest(sessions, data, monkeypatch=monkeypatch)
    assert response.status_code == 200 and not response.json()["ignored"]
    event_id = response.json()["id"]
    async with sessions.begin() as db:
        (await db.get(WhatsAppEvent, event_id)).received_at = received_at
    await _process(sessions, CaptureProvider(), event_id)
    async with sessions() as db:
        stored = await db.get(WhatsAppEvent, event_id)
        assert stored.status == "processed" and stored.inbound_authenticity == "signature_verified"
    return event_id


@pytest.mark.parametrize(
    ("phase", "has_failure"),
    [("before_live_proof", True), ("during_live_proof", True), ("before_live_proof", False)],
)
async def test_pending_reconciliation_holds_next_voucher_until_exact_failure_is_recovered(
    session_maker, monkeypatch, phase, has_failure
):
    _, carrier, sender = await authorize(session_maker)
    clock = [NOW]
    monkeypatch.setattr(callbacks, "utcnow", lambda: clock[0])
    monkeypatch.setattr(settings, "whatsapp_allowed_phone_number_ids", PHONE_NUMBER_ID)
    received, release = asyncio.Event(), asyncio.Event()
    send = sender.send_voucher_template

    async def late_response(**kwargs):
        result = await send(**kwargs)
        clock[0] += timedelta(hours=1)
        if has_failure:
            await receive_status(session_maker, result.provider_message_id, clock[0], monkeypatch)
        received.set()
        await release.wait()
        return result

    def journal_unavailable(_conn, _cursor, statement, *_rest):
        if "wa_status_id_keys_v1(payload) && ARRAY[md5(" in statement:
            raise ConnectionRefusedError

    monkeypatch.setattr(sender, "send_voucher_template", late_response)
    event.listen(Engine, "before_cursor_execute", journal_unavailable)
    try:
        async with asyncio.timeout(15), asyncio.TaskGroup() as tasks:
            previous = tasks.create_task(
                scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: clock[0])
            )
            await received.wait()
            next_id, next_carrier, next_sender = await authorize_next_voucher(session_maker)
            next_sender.answers = [accepted("wamid.next.voucher")]

            async def publish_exact_response():
                release.set()
                assert await previous
                async with session_maker() as db:
                    first = (await db.scalars(select(Send))).one()
                    assert first.status == "accepted" and first.evidence[SCHEDULED_RECEIPT_RECHECK]
                    assert await db.scalar(select(Callback.id)) is None
                    # A journal outage holds only this branch, UUID and route.
                    frozen = dict(
                        customer_uuid=first.easyweek_customer_uuid,
                        company_id=COMPANY_ID,
                        sender_digest=first.sender_digest,
                        recipient_digest=first.recipient_digest,
                    )
                    for foreign in (
                        {"customer_uuid": person(2)["customer_uuid"]},
                        {"company_id": COMPANY_ID + 1},
                        {"sender_digest": "a" * 64},
                        {"recipient_digest": "b" * 64},
                    ):
                        assert await scheduled_failure_blocker(db, **(frozen | foreign)) is None

            if phase == "before_live_proof":
                await publish_exact_response()
            else:
                next_carrier.reader_obj = _MutatingHistoryReader(batch_id=next_id, during=publish_exact_response)
            assert await scheduled_dispatch.run_due_once(session_maker, transports=next_carrier, now=lambda: clock[0])
            assert sender.count == 1 and next_sender.count == 0
            assert bool(next_carrier.reader_obj.history_calls) == (phase == "during_live_proof")
            assert await reports(session_maker) == (
                [("attempted", None), ("waiting", FAILURE_EVIDENCE_UNCERTAIN)],
                [("accepted", 1)],
            )
    finally:
        event.remove(Engine, "before_cursor_execute", journal_unavailable)

    clock[0] += timedelta(minutes=6)
    await scheduled_dispatch.recover_stale_claims(session_maker, now=clock[0])
    assert await scheduled_dispatch.run_due_once(session_maker, transports=next_carrier, now=lambda: clock[0])
    if has_failure:
        assert await reports(session_maker) == (
            [("attempted", None), ("excluded", SERIOUS_DELIVERY_FAILURE)],
            [("failed", 1)],
        )
        assert next_sender.count == 0
    else:
        assert await reports(session_maker) == (
            [("attempted", None), ("attempted", None)],
            [("accepted", 1), ("accepted", 1)],
        )
        assert next_sender.count == 1


@pytest.mark.parametrize(
    ("phase", "missing", "foreign_recipient", "read_first"),
    [
        ("early", "recipient", False, False),
        ("late", "recipient", False, False),
        ("owned", "recipient", False, False),
        ("early", "sender", False, True),
        ("late", "sender", False, True),
        ("owned", "sender", False, True),
        ("early", "sender", True, False),
        ("late", "sender", True, False),
    ],
)
async def test_signed_failure_with_partial_route_in_any_order(
    session_maker, monkeypatch, phase, missing, foreign_recipient, read_first
):
    _, carrier, sender = await authorize(session_maker)
    clock = [NOW]
    monkeypatch.setattr(callbacks, "utcnow", lambda: clock[0])
    # Accept the synthetic webhook even when its sender is missing.
    monkeypatch.setattr(settings, "whatsapp_allowed_phone_number_ids", "")
    send = sender.send_voucher_template
    message_id = "wamid.partial.route"
    sender.answers = [accepted(message_id)]
    facts_before_response = []

    async def receive():
        if read_first:
            await receive_status(session_maker, message_id, clock[0], monkeypatch, kind="read")
            clock[0] += timedelta(seconds=1)
        return await receive_status(
            session_maker, message_id, clock[0], monkeypatch, missing=missing, foreign_recipient=foreign_recipient
        )

    async def respond(**kwargs):
        result = await send(**kwargs)
        if phase == "late":
            clock[0] += timedelta(hours=1)
        if phase != "owned":
            await receive()
            async with session_maker() as db:
                facts_before_response.extend(
                    await db.execute(select(Callback.match_state, Callback.send_id).where(Callback.kind == "failed"))
                )
        return result

    monkeypatch.setattr(sender, "send_voucher_template", respond)
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: clock[0])
    if phase == "owned":
        await receive()
    assert facts_before_response == ([("unmatched", None)] if phase == "early" and not foreign_recipient else [])
    async with session_maker() as db:
        first = (await db.scalars(select(Send))).one()
        assert first.provider_message_id == message_id and first.status == ("read" if read_first else "accepted")
        assert first.contradiction_count == 0
        fact = await db.scalar(select(Callback).where(Callback.kind == "failed"))
        if foreign_recipient:
            assert fact is None
        else:
            assert fact is not None and fact.send_id == first.id
            assert fact.match_state == "conflicting" and not fact.route_proven
            assert fact.authenticity == "signature_verified" and fact.meta_error_code == 131026
            assert fact.reason_code == callbacks.CONFLICT_ROUTE_UNVERIFIABLE
    _, next_carrier, next_sender = await authorize_next_voucher(session_maker)
    next_sender.answers = [accepted("wamid.independent.voucher")]
    assert await scheduled_dispatch.run_due_once(session_maker, transports=next_carrier, now=lambda: clock[0])
    states, sends = await reports(session_maker)
    if foreign_recipient:
        assert states[-1] == ("attempted", None) and next_sender.count == 1
    else:
        assert states[-1] == ("waiting", FAILURE_EVIDENCE_UNCERTAIN) and next_sender.count == 0
    assert len(sends) == sender.count + next_sender.count
