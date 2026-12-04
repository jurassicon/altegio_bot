"""Admission for delivery evidence left by the pre-chronology webhook workers."""

from datetime import timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert

from altegio_bot.campaigns.easyweek_voucher_followup import callbacks, scheduled_dispatch
from altegio_bot.campaigns.easyweek_voucher_production import delivery_evidence
from altegio_bot.models.models import EasyWeekVoucherFollowupCallback as Callback
from altegio_bot.models.models import EasyWeekVoucherFollowupSend as Send
from altegio_bot.models.models import EasyWeekVoucherProductionDeliveryFailure as Failure
from altegio_bot.models.models import WhatsAppEvent
from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
    NOW,
    PERIOD_END,
    PERIOD_START,
    person,
    seed_source_batch,
)
from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import accepted
from altegio_bot.tests.test_easyweek_scheduled_evidence_order import enqueue
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize, authorize_next_voucher, reports
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_whatsapp_consent_ledger import CaptureProvider, _process


@pytest.mark.parametrize("repeat", ["signed", "previous_signed", "unsigned", "foreign", "another_id"])
async def test_processed_signature_for_historical_unverified_original(session_maker, monkeypatch, repeat):
    batch, carrier, sender = await authorize(session_maker)
    if repeat == "previous_signed":
        batch, _ = await seed_source_batch(
            session_maker,
            slots=[{"state": "accepted", "reuse_card": True, "booking_uuid": person(25)["booking_uuid"]}],
            period_start=PERIOD_START - timedelta(days=31),
            period_end=PERIOD_END - timedelta(days=31),
        )
    original_id = f"wamid.b{batch}s1"

    async def old_insert(session, values, *, table=Failure):
        # Exactly the old idempotency rule: a later signature on the same fact
        # did not replace the first unsigned fact or its original event pointer.
        stmt = insert(table).values(**values).on_conflict_do_nothing(index_elements=["fact_key"]).returning(table.id)
        return await session.scalar(stmt)

    with monkeypatch.context() as patch:
        patch.setattr(delivery_evidence, "_insert_fact", old_insert)
        original = await enqueue(session_maker, patch, original_id, "failed", signed=False, title="first")
        await _process(session_maker, CaptureProvider(), original)
        repeated = await enqueue(
            session_maker,
            patch,
            "wamid.other" if repeat == "another_id" else original_id,
            "failed",
            signed=repeat != "unsigned",
            title="separate envelope",
            recipient=person(2)["phone"] if repeat == "foreign" else None,
        )
        await _process(session_maker, CaptureProvider(), repeated)
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert sender.count == int(repeat not in {"signed", "previous_signed"})
    if repeat == "previous_signed":
        assert await reports(session_maker) == ([("excluded", "followup_serious_delivery_failure")], [])
    if repeat == "signed":
        assert await reports(session_maker) == ([("waiting", "followup_delivery_failure_uncertain")], [])
    async with session_maker() as db:
        fact = await db.scalar(select(Failure).where(Failure.whatsapp_event_id == original))
        assert fact.authenticity == "unverified" and fact.provider_message_id == original_id
        assert (await db.get(WhatsAppEvent, repeated)).status == "processed"


@pytest.mark.parametrize(
    ("failed_offset", "route", "expected_posts"),
    [
        (-1, "exact", 1),
        (1, "exact", 0),
        (0, "exact", 0),
        (None, "exact", 0),
        (-1, "missing", 0),
        (-1, "foreign", 1),
        (-1, "other_success_time_unknown", 0),
    ],
)
async def test_read_precedes_processing_of_historical_failure(
    session_maker, monkeypatch, failed_offset, route, expected_posts
):
    _, first, sender = await authorize(session_maker)
    message_id = "wamid.historical.transient"
    sender.answers = [accepted(message_id)]
    assert await scheduled_dispatch.run_due_once(session_maker, transports=first, now=lambda: NOW)
    read = await enqueue(session_maker, monkeypatch, message_id, "read")
    await _process(session_maker, CaptureProvider(), read)

    if route == "other_success_time_unknown":
        delivery = await enqueue(session_maker, monkeypatch, message_id, "delivered", event_at=None)
        await _process(session_maker, CaptureProvider(), delivery)

    async def old_verdict(db, row, event_at):
        assert row.status == "read"
        return callbacks.CONFLICT_AFTER_SUCCESS

    with monkeypatch.context() as patch:
        # A read was already projected. The earlier worker classified the
        # failure on its current row status, regardless of Meta's event time.
        patch.setattr(callbacks, "_failure_after_success", old_verdict)
        failed = await enqueue(
            session_maker,
            patch,
            message_id,
            "failed",
            error_code=131000,
            event_at=NOW + timedelta(seconds=failed_offset) if failed_offset is not None else None,
            recipient={"missing": " ", "foreign": person(2)["phone"]}.get(route),
        )
        await _process(session_maker, CaptureProvider(), failed)

    _, second, next_sender = await authorize_next_voucher(session_maker)
    next_sender.answers = [accepted("wamid.historical.next")]
    assert await scheduled_dispatch.run_due_once(session_maker, transports=second, now=lambda: NOW)
    assert next_sender.count == expected_posts
    states, sends = await reports(session_maker)
    assert states[-1] == (("attempted", None) if expected_posts else ("waiting", "followup_delivery_failure_uncertain"))
    assert sends[0] == ("read", 1)
    async with session_maker() as db:
        fact = await db.scalar(select(Callback).where(Callback.whatsapp_event_id == failed))
        assert fact.match_state == "conflicting" and not fact.route_proven
        assert (await db.get(Send, fact.send_id)).status == "read"
