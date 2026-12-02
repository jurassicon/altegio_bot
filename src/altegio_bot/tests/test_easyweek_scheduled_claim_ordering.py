"""Evidence accepted while another voucher is about to spend its follow-up."""

from datetime import timedelta

import pytest
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import DBAPIError

from altegio_bot.campaigns.easyweek_voucher_followup import callbacks, pending_statuses, scheduled_dispatch
from altegio_bot.campaigns.easyweek_voucher_production import delivery_evidence, ledger
from altegio_bot.models.models import (
    VOUCHER_PRODUCTION_ITEM_SEND_CLAIMED,
    VOUCHER_PRODUCTION_ITEM_SEND_UNKNOWN,
)
from altegio_bot.models.models import (
    EasyWeekVoucherProductionDeliveryFailure as PrimaryFailure,
)
from altegio_bot.settings import settings
from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
    NOW,
    PERIOD_END,
    PERIOD_START,
    PHONE_NUMBER_ID,
    person,
    seed_source_batch,
)
from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import accepted
from altegio_bot.tests.test_easyweek_scheduled_evidence_order import enqueue
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize, authorize_next_voucher, reports
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_easyweek_scheduled_primary_inflight import claim_earlier_voucher
from altegio_bot.tests.test_easyweek_voucher_delivery_failures import _accept
from altegio_bot.tests.test_whatsapp_consent_ledger import CaptureProvider, _process


@pytest.fixture(autouse=True)
def synthetic_sender(monkeypatch):
    monkeypatch.setattr(settings, "whatsapp_allowed_phone_number_ids", PHONE_NUMBER_ID)


@pytest.mark.parametrize("foreign", [False, True])
async def test_new_primary_claim_after_status_id_discovery(session_maker, monkeypatch, foreign):
    _, carrier, sender = await authorize(session_maker)
    message_id = "wamid.racing.primary"
    lock_statuses = pending_statuses.lock_status_ids
    event_id = None

    async def admit_primary_before_fencing(session, ids):
        nonlocal event_id
        if message_id not in ids and event_id is None:
            # Three separate committed transactions after the scheduler's snapshot.
            # The status webhook also passes through this hook with its *own* ID.
            earlier = await claim_earlier_voucher(session_maker, monkeypatch, customer=2 if foreign else 1)
            assert (await _accept(session_maker, earlier, message_id)).applied
            event_id = await enqueue(
                session_maker, monkeypatch, message_id, "failed", recipient=person(2 if foreign else 1)["phone"]
            )
        await lock_statuses(session, ids)

    monkeypatch.setattr(pending_statuses, "lock_status_ids", admit_primary_before_fencing)
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert event_id is not None
    assert sender.count == int(foreign)
    if not foreign:
        assert await reports(session_maker) == ([("waiting", pending_statuses.PENDING_STATUS)], [])
        await _process(session_maker, CaptureProvider(), event_id)
        assert await scheduled_dispatch.run_due_once(
            session_maker, transports=carrier, now=lambda: NOW + timedelta(minutes=6)
        )
        assert await reports(session_maker) == ([("excluded", "followup_serious_delivery_failure")], [])


@pytest.mark.parametrize("late_answer", [False, True], ids=["new-primary", "recovered-primary"])
async def test_primary_writer_cannot_commit_after_the_final_status_check(session_maker, monkeypatch, late_answer):
    _, carrier, sender = await authorize(session_maker)
    if late_answer:
        earlier = await claim_earlier_voucher(session_maker, monkeypatch)
        recovered = await ledger.record_item_outcome(
            session_maker,
            batch_id=earlier,
            slot=1,
            status=VOUCHER_PRODUCTION_ITEM_SEND_UNKNOWN,
            expected_statuses=frozenset({VOUCHER_PRODUCTION_ITEM_SEND_CLAIMED}),
            attempt_outcome="unknown",
            reconciliation_required=True,
        )
        assert recovered.applied

    get_header = ledger._header_by_id

    async def cap_competing_wait(session, *args, **kwargs):
        await session.execute(text("SET LOCAL lock_timeout = '150ms'"))
        return await get_header(session, *args, **kwargs)

    spend = scheduled_dispatch.send_ledger.spend_attempt

    async def compete_at_spend(session, row, **kwargs):
        # A second SELECT would pass the earlier test, but leave a writer
        # free to commit at this point. Exercise both real writer transactions.
        with monkeypatch.context() as patch:
            patch.setattr(ledger, "_header_by_id", cap_competing_wait)
            with pytest.raises(DBAPIError) as blocked:
                if late_answer:
                    await ledger.record_item_outcome(
                        session_maker,
                        batch_id=earlier,
                        slot=1,
                        status="provider_accepted",
                        expected_statuses=frozenset({VOUCHER_PRODUCTION_ITEM_SEND_UNKNOWN}),
                        provider_message_id="wamid.late.primary",
                        attempt_outcome="provider_accepted",
                    )
                else:
                    await claim_earlier_voucher(session_maker, monkeypatch)
            assert blocked.value.orig.sqlstate == "55P03"
        return await spend(session, row, **kwargs)

    monkeypatch.setattr(scheduled_dispatch.send_ledger, "spend_attempt", compete_at_spend)
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert sender.count == 1


@pytest.mark.parametrize("kind", ["read", "delivered"])
@pytest.mark.parametrize("case", ["queued", "processed", "foreign_recipient", "unrelated_id", "unsigned", "no_failure"])
async def test_previous_signed_success_reaches_the_same_decision_across_inbox_order(
    session_maker, monkeypatch, kind, case
):
    monkeypatch.setattr(callbacks, "utcnow", lambda: NOW)
    _, first, sender = await authorize(session_maker)
    message_id = "wamid.previous.transient"
    sender.answers = [accepted(message_id)]
    assert await scheduled_dispatch.run_due_once(session_maker, transports=first, now=lambda: NOW)
    if case != "no_failure":
        failure = await enqueue(
            session_maker, monkeypatch, message_id, "failed", error_code=131000, event_at=NOW + timedelta(seconds=1)
        )
        await _process(session_maker, CaptureProvider(), failure)
    _, second, next_sender = await authorize_next_voucher(session_maker)
    success = await enqueue(
        session_maker,
        monkeypatch,
        "wamid.unrelated" if case == "unrelated_id" else message_id,
        kind,
        signed=case != "unsigned",
        recipient=person(2)["phone"] if case == "foreign_recipient" else None,
    )
    if case == "processed":
        await _process(session_maker, CaptureProvider(), success)
    assert await scheduled_dispatch.run_due_once(
        session_maker, transports=second, now=lambda: NOW + timedelta(seconds=3)
    )
    if case in ("queued", "processed"):
        assert next_sender.count == 0
        if case == "queued":
            assert (await reports(session_maker))[0][-1] == ("waiting", pending_statuses.PENDING_STATUS)
            await _process(session_maker, CaptureProvider(), success)
            assert await scheduled_dispatch.run_due_once(
                session_maker, transports=second, now=lambda: NOW + timedelta(minutes=6)
            )
        assert (await reports(session_maker))[0][-1] == ("waiting", "followup_delivery_failure_uncertain")
        assert next_sender.count == 0
    else:
        assert next_sender.count == 1


@pytest.mark.parametrize("kind", ["delivered", "read"])
@pytest.mark.parametrize(
    "case",
    [
        "queued",
        "processed",
        "legacy_queued",
        "legacy_processed",
        "unsigned_failure",
        "unsigned_success",
        "foreign_recipient",
        "unrelated_id",
        "no_failure",
    ],
)
async def test_previous_primary_success_reaches_the_same_decision_across_inbox_order(
    session_maker, monkeypatch, kind, case
):
    batch, carrier, sender = await authorize(session_maker)
    previous, _ = await seed_source_batch(
        session_maker,
        slots=[{"state": "accepted", "reuse_card": True, "booking_uuid": person(25)["booking_uuid"]}],
        period_start=PERIOD_START - timedelta(days=31),
        period_end=PERIOD_END - timedelta(days=31),
    )
    message_id = f"wamid.b{previous}s1"
    if case != "no_failure":
        first_signed = not case.startswith("legacy") and case != "unsigned_failure"
        failure = await enqueue(
            session_maker, monkeypatch, message_id, "failed", signed=first_signed, error_code=131000, title="first"
        )
        await _process(session_maker, CaptureProvider(), failure)
        if case.startswith("legacy"):
            # Older deployments kept the first projection when the signed copy arrived.
            async def keep_first(db, values, *, table=PrimaryFailure):
                statement = insert(table).values(**values).on_conflict_do_nothing(index_elements=["fact_key"])
                return await db.scalar(statement.returning(table.id))

            with monkeypatch.context() as patch:
                patch.setattr(delivery_evidence, "_insert_fact", keep_first)
                repeated = await enqueue(session_maker, patch, message_id, "failed", error_code=131000, title="repeat")
                await _process(session_maker, CaptureProvider(), repeated)
            async with session_maker() as db:
                fact = await db.scalar(select(PrimaryFailure).where(PrimaryFailure.whatsapp_event_id == failure))
                assert fact.authenticity == "unverified"

    success = None
    if case in {"queued", "legacy_queued"}:
        lock_status_ids = pending_statuses.lock_status_ids

        async def enqueue_at_final_check(db, ids):
            nonlocal success
            # Ingress commits after live preflight and immediately before
            # the final claim fences these IDs. Its own fence contains only
            # the previous primary's ID.
            if f"wamid.b{batch}s1" in ids and success is None:
                success = await enqueue(session_maker, monkeypatch, message_id, kind)
            await lock_status_ids(db, ids)

        monkeypatch.setattr(pending_statuses, "lock_status_ids", enqueue_at_final_check)
    else:
        success = await enqueue(
            session_maker,
            monkeypatch,
            "wamid.unrelated" if case == "unrelated_id" else message_id,
            kind,
            signed=case != "unsigned_success",
            recipient=person(2)["phone"] if case == "foreign_recipient" else None,
        )
        if case in {"processed", "legacy_processed"}:
            await _process(session_maker, CaptureProvider(), success)

    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert success is not None
    if case in {"queued", "legacy_queued"}:
        assert sender.count == 0
        assert await reports(session_maker) == ([("waiting", pending_statuses.PENDING_STATUS)], [])
        await _process(session_maker, CaptureProvider(), success)
        assert await scheduled_dispatch.run_due_once(
            session_maker, transports=carrier, now=lambda: NOW + timedelta(minutes=6)
        )
    if case in {"queued", "legacy_queued", "processed", "legacy_processed"}:
        assert sender.count == 0
        assert await reports(session_maker) == ([("waiting", "followup_delivery_failure_uncertain")], [])
    else:
        assert sender.count == 1
