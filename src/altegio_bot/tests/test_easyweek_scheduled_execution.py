"""Authorized primary DELIVER -> due check -> the one durable follow-up POST."""

import asyncio
from datetime import timedelta

import pytest
import respx
from pydantic import SecretStr
from sqlalchemy import delete, insert, select

from altegio_bot.campaigns.easyweek_voucher_followup import scheduled_dispatch as scheduler
from altegio_bot.campaigns.easyweek_voucher_followup.schedule import stop_schedule
from altegio_bot.campaigns.easyweek_voucher_followup.schedule_authorisation import ScheduleSelection
from altegio_bot.campaigns.easyweek_voucher_production import operations
from altegio_bot.models.models import (
    EasyWeekVoucherFollowupSchedule as Schedule,
)
from altegio_bot.models.models import (
    EasyWeekVoucherFollowupScheduleItem as Position,
)
from altegio_bot.models.models import (
    EasyWeekVoucherFollowupSend as Send,
)
from altegio_bot.models.models import (
    EasyWeekVoucherProductionBatch as Batch,
)
from altegio_bot.models.models import (
    EasyWeekVoucherProductionBatchAttempt as Attempt,
)
from altegio_bot.models.models import (
    EasyWeekVoucherProductionBatchItem as Source,
)
from altegio_bot.models.models import (
    EasyWeekVoucherProductionDeliveryReceipt as Receipt,
)
from altegio_bot.models.models import (
    EasyWeekVoucherProductionOperation as Operation,
)
from altegio_bot.settings import settings
from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
    ATTEMPTED_AT,
    NOW,
    PERIOD_END,
    PERIOD_START,
    location_map,
    person,
    seed_source_batch,
)
from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
    CountingSender,
    StubTransports,
    principal,
    seed_customer_reply,
    seed_ready_batch,
)
from altegio_bot.tests.test_easyweek_voucher_followup_preview import FakeHistoryReader


@pytest.fixture(autouse=True)
def synthetic(monkeypatch):
    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key", SecretStr("k" * 48))
    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key_id", "test-key-1")
    monkeypatch.setattr(settings, "easyweek_location_map", location_map())
    monkeypatch.setattr(settings, "easyweek_voucher_followup_send_enabled", True)
    monkeypatch.setattr(settings, "easyweek_voucher_followup_executor_enabled", True)
    monkeypatch.setattr(settings, "easyweek_voucher_followup_scheduler_enabled", True)
    with respx.mock(assert_all_called=False, assert_all_mocked=True):
        yield


async def authorize(session_maker, *, mode="delivered_unread", slots=None, start=1, end=30, batch_id=None):
    """Use real primary offer/confirm; replay the synthetic source outcomes afterwards."""
    if batch_id is None:
        batch_id = await seed_ready_batch(session_maker, slots=slots or [{"state": "delivered"}])
    fields = (
        "status",
        "send_claimed_at",
        "send_attempted_at",
        "send_attempt_count",
        "outbound_intent_uuid",
        "provider_message_id",
        "provider_accepted_at",
        "delivered_at",
        "read_at",
    )
    async with session_maker.begin() as session:
        batch = await session.get(Batch, batch_id)
        items = list(await session.scalars(select(Source).where(Source.batch_id == batch_id).order_by(Source.slot)))
        saved = {row.id: {field: getattr(row, field) for field in fields} for row in items}
        # The shared fixture describes an already-sent batch. Keep the original
        # signed receipts and exact route evidence for replay after DELIVER.
        receipts = (
            (
                await session.execute(
                    delete(Receipt.__table__).where(Receipt.batch_id == batch_id).returning(Receipt.__table__)
                )
            )
            .mappings()
            .all()
        )
        attempts = (
            (
                await session.execute(
                    delete(Attempt.__table__).where(Attempt.batch_id == batch_id).returning(Attempt.__table__)
                )
            )
            .mappings()
            .all()
        )
        for row in items:
            for field in fields:
                setattr(row, field, {"send_attempt_count": 0, "status": "paid"}.get(field))
        targets = operations.StageTargets(
            tuple(row.slot for row in items),
            len(items),
            0,
            len(items),
            batch.total_exposure_minor,
            0,
            batch.total_issue_price_minor,
        )
    issued = ATTEMPTED_AT - timedelta(minutes=1)
    approval = await operations.store_approval(
        session_maker,
        principal=principal(),
        stage="deliver",
        campaign_run_id=batch.campaign_run_id,
        batch_id=batch_id,
        targets=targets,
        plan_digest="d" * 64,
        plan_issued_at=issued,
        ttl=timedelta(minutes=5),
        campaign_period_start=batch.campaign_period_start,
        campaign_period_end=batch.campaign_period_end,
        issuer_pinned=True,
        issuer_membership_proven=True,
        runtime_identity_bound=True,
        baseline_version=batch.baseline_version,
        frozen_digest=batch.frozen_digest,
        request_schema_version=batch.request_schema_version,
        product_contract_version=batch.product_contract_version,
        schedule=ScheduleSelection(audience_mode=mode, start_days=start, end_days=end),
    )
    accepted = await operations.confirm_approval(
        session_maker,
        approval_id=approval.id,
        principal=principal(),
        confirmed_count=len(items),
        confirmed_amount_minor=0,
        now=issued,
        confirmed_followup_digest=approval.followup_rule["confirmation_digest"],
    )
    assert accepted.accepted, accepted.reasons
    async with session_maker.begin() as session:
        op = await session.get(Operation, accepted.operation.id)
        op.status = "completed"
        op.finished_at = ATTEMPTED_AT
        for item_id, facts in saved.items():
            row = await session.get(Source, item_id)
            for field, value in facts.items():
                setattr(row, field, value)
        if attempts:
            await session.execute(
                insert(Attempt.__table__), [dict(a, production_approval_id=approval.id) for a in attempts]
            )
        if receipts:
            await session.execute(insert(Receipt.__table__), receipts)
    sender = CountingSender()
    return batch_id, StubTransports(reader=FakeHistoryReader(batch_id=batch_id), sender=sender), sender


async def authorize_next_voucher(session_maker, *, slots=None):
    """Authorize a different voucher while retaining the original customer's identity."""
    batch_id, _ = await seed_source_batch(
        session_maker,
        slots=slots or [{"state": "delivered", "reuse_card": True, "booking_uuid": person(25)["booking_uuid"]}],
        period_start=PERIOD_START - timedelta(days=31),
        period_end=PERIOD_END - timedelta(days=31),
    )
    return await authorize(session_maker, batch_id=batch_id)


async def reports(sessions):
    async with sessions() as db:
        positions = list(await db.scalars(select(Position).order_by(Position.id)))
        sends = list(await db.scalars(select(Send).order_by(Send.id)))
        return [(row.status, row.reason_code) for row in positions], [(row.status, row.attempt_count) for row in sends]


@pytest.mark.parametrize(
    ("mode", "state"),
    [
        ("delivered_unread", "delivered"),
        ("delivered_unread_or_read", "read"),
    ],
)
async def test_thanks_in_both_authorized_filters_can_spend_one_attempt(session_maker, mode, state):
    _, carrier, sender = await authorize(session_maker, mode=mode, slots=[{"state": state}])
    await seed_customer_reply(session_maker)
    outcomes = await asyncio.gather(
        *(scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW) for _ in range(2))
    )
    assert sorted(outcomes) == [False, True]
    assert await reports(session_maker) == ([("attempted", None)], [("accepted", 1)])
    assert sender.count == 1
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)


async def test_scheduled_callback_before_acceptance_then_read_updates_only_its_followup(session_maker):
    from altegio_bot.campaigns.easyweek_voucher_followup import callbacks
    from altegio_bot.models.models import EasyWeekVoucherFollowupCallback
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import person_phone, status_payload

    batch_id, carrier, _ = await authorize(session_maker)
    source_facts = select(
        Source.status, Source.send_attempt_count, Source.delivered_at, Source.read_at, Source.provider_message_id
    ).where(Source.batch_id == batch_id)
    async with session_maker() as db:
        before = (await db.execute(source_facts)).one()

    class CallbackSender(CountingSender):
        async def send_voucher_template(self, **kwargs):
            answer = await super().send_voucher_template(**kwargs)
            payload = status_payload(
                provider_message_id=answer.provider_message_id,
                kind="delivered",
                recipient_phone=kwargs["to_e164"],
                phone_number_id=kwargs["phone_number_id"],
                event_at=NOW,
            )
            async with session_maker.begin() as db:
                early = await callbacks.record_unmatched_followup_callback(
                    db, status=payload, kind="delivered", signature_verified=True, observed_at=NOW
                )
                assert early.stored
            return answer

    carrier.sender_obj = sender = CallbackSender()
    assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert await reports(session_maker) == ([("attempted", None)], [("delivered", 1)])
    async with session_maker.begin() as db:
        spent = await db.scalar(select(Send))
        assert spent.run_id is None and spent.schedule_item_id is not None
        later = NOW + timedelta(hours=1)
        late = await callbacks.record_followup_callback(
            db,
            status=status_payload(
                provider_message_id=spent.provider_message_id,
                kind="read",
                recipient_phone=person_phone(1),
                event_at=later,
            ),
            kind="read",
            signature_verified=True,
            observed_at=later,
        )
        assert late.advanced and late.stored
        facts = list(await db.scalars(select(EasyWeekVoucherFollowupCallback)))
        assert {f.kind for f in facts} == {"read", "delivered"}
        assert all(f.run_id is None and f.send_id == spent.id and f.route_proven for f in facts)
        assert (await db.execute(source_facts)).one() == before
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: later)
    assert await reports(session_maker) == ([("attempted", None)], [("read", 1)])
    assert sender.count == 1


@pytest.mark.parametrize(
    ("spec", "receipt", "expected"),
    [
        ({"state": "delivered"}, "STOP", "excluded"),
        ({"state": "accepted"}, None, "waiting"),
        ({"state": "read"}, None, "excluded"),
        ({"state": "delivered", "receipt_proven": False}, None, "waiting"),
        ({"state": "delivered", "route_unproven": True}, None, "unknown"),
    ],
)
async def test_positive_evidence_and_consent_are_required(session_maker, spec, receipt, expected):
    _, carrier, sender = await authorize(session_maker, slots=[spec])
    await seed_customer_reply(session_maker)
    if receipt:
        await seed_customer_reply(session_maker, text=receipt, now=NOW + timedelta(seconds=1))
    await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW + timedelta(seconds=2))
    positions, sends = await reports(session_maker)
    assert positions[0][0] == expected
    assert not sends and sender.count == 0


async def test_partial_source_different_anchors_and_expiry(session_maker):
    _, carrier, sender = await authorize(
        session_maker,
        slots=[
            {"state": "delivered", "attempted_at": NOW - timedelta(days=1)},
            {"state": "delivered", "attempted_at": NOW - timedelta(hours=5)},
            {"state": "delivered", "attempted_at": NOW - timedelta(days=2)},
            {"attempted": False, "status": "paid", "state": "unsent"},
        ],
        end=2,
    )
    for _ in range(3):
        assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    positions, sends = await reports(session_maker)
    assert [state for state, _ in positions] == ["attempted", "waiting", "expired", "excluded"]
    assert sends == [("accepted", 1)] and sender.count == 1


async def test_stop_before_first_claim_blocks_manual_and_scheduled(session_maker):
    from altegio_bot.campaigns.easyweek_voucher_followup.send_ledger import unsendable_source_items

    batch_id, carrier, sender = await authorize(session_maker)
    async with session_maker() as db:
        rule = await db.scalar(select(Schedule.id))
    assert await stop_schedule(session_maker, batch_id=batch_id, schedule_id=rule, principal="ops")
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    async with session_maker() as db:
        reasons = await unsendable_source_items(db, source_batch_id=batch_id)
        assert len(reasons) == 1 and set(reasons.values()) == {"followup_terminally_stopped"}
    assert sender.count == 0


async def test_terminal_stop_received_during_history_cancels_the_inflight_check(session_maker):
    from altegio_bot.tests.test_easyweek_voucher_followup_send import _MutatingHistoryReader

    batch_id, carrier, sender = await authorize(session_maker)
    async with session_maker() as db:
        schedule_id = await db.scalar(select(Schedule.id))

    async def stop():
        assert await stop_schedule(session_maker, batch_id=batch_id, schedule_id=schedule_id, principal="operator")

    carrier.reader_obj = _MutatingHistoryReader(batch_id=batch_id, during=stop)
    await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert await reports(session_maker) == ([("stopped", "schedule_stopped")], [])
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert sender.count == 0


async def test_restart_after_committed_claim_never_reposts(session_maker, monkeypatch):
    _, carrier, sender = await authorize(session_maker)

    async def crash(*args, **kwargs):
        raise asyncio.CancelledError()

    monkeypatch.setattr(scheduler.send_dispatch, "deliver_claimed", crash)
    with pytest.raises(asyncio.CancelledError):
        await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert await reports(session_maker) == ([("attempted", None)], [("claimed", 1)])
    await scheduler.recover_stale_claims(session_maker, now=NOW + timedelta(hours=1))
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW + timedelta(hours=1))
    assert await reports(session_maker) == ([("attempted", None)], [("unknown", 1)])
    assert sender.count == 0


@pytest.mark.parametrize(("mode", "posts"), [("delivered_unread", 0), ("delivered_unread_or_read", 1)])
async def test_read_changes_during_live_history(session_maker, mode, posts):
    from altegio_bot.tests.test_easyweek_voucher_followup_send import _mark_read, _MutatingHistoryReader

    batch_id, carrier, sender = await authorize(session_maker, mode=mode)

    async def late_read():
        await _mark_read(session_maker, batch_id=batch_id, slot=1, index=1)

    carrier.reader_obj = _MutatingHistoryReader(batch_id=batch_id, during=late_read)
    await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    states, sends = await reports(session_maker)
    assert sender.count == len(sends) == posts
    assert states[0][0] == ("attempted" if posts else "excluded")
    if posts:
        async with session_maker() as db:
            assert await db.scalar(select(Send.group_code)) == "read"


async def test_pending_thanks_waits_and_becomes_eligible_after_processing(session_maker):
    from altegio_bot.whatsapp_consent import apply_inbound_consent

    _, carrier, sender = await authorize(session_maker)
    event_id = await seed_customer_reply(session_maker, pending=True)
    assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert await reports(session_maker) == ([("waiting", "followup_consent_pending_inbound")], [])
    assert sender.count == 0
    await apply_inbound_consent(session_maker, event_id=event_id)
    await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW + scheduler.RECHECK_INTERVAL)
    assert sender.count == 1


async def test_stale_preclaim_check_restarts_but_respects_a_new_booking(session_maker):
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import person
    from altegio_bot.tests.test_easyweek_voucher_followup_preview import booking

    _, carrier, sender = await authorize(session_maker)
    async with session_maker.begin() as db:
        progressed, work = await scheduler._lease(db, NOW)
    assert progressed and work is not None
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    await seed_customer_reply(session_maker)
    uuid = person(1)["customer_uuid"]
    carrier.reader_obj.bookings = {
        uuid: [booking(index=1, customer_uuid=uuid, start=NOW + timedelta(days=5), completed=False)]
    }
    assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW + scheduler.CHECK_LEASE)
    assert await reports(session_maker) == ([("excluded", "followup_future_booking_active")], [])
    assert sender.count == 0


async def test_manual_and_scheduled_claims_compete_for_one_post(session_maker, monkeypatch):
    from altegio_bot.campaigns.easyweek_voucher_followup import send_dispatch, send_ledger
    from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import build_preview, confirm, offer

    monkeypatch.setattr(settings, "ops_secret", "synthetic-ops-signing")
    batch_id, carrier, sender = await authorize(session_maker)
    await build_preview(session_maker, batch_id=batch_id, reader=carrier.reader_obj)
    decision = await confirm(session_maker, plan=await offer(session_maker, batch_id=batch_id))
    assert decision.accepted
    run = await send_ledger.claim_next_run(session_maker, owner="manual", now=NOW)
    assert run is not None
    await asyncio.gather(
        scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW),
        send_dispatch.execute_run(session_maker, run=run, owner="manual", transports=carrier, now=lambda: NOW),
    )
    _, sends = await reports(session_maker)
    assert sender.count == sum(count for _, count in sends) == 1


async def test_throttled_check_obeys_retry_after_and_window(session_maker):
    import httpx

    from altegio_bot.easyweek_client import EasyWeekClient

    batch_id, carrier, sender = await authorize(session_maker)

    calls = []

    def throttled(request):
        calls.append((request.method, request.url.path.rsplit("/", 1)[-1]))
        return httpx.Response(429, headers={"Retry-After": "3600"})

    async with EasyWeekClient(
        api_key="synthetic", workspace_slug="synthetic", transport=httpx.MockTransport(throttled)
    ) as reader:
        carrier.reader_obj.list_customer_bookings = reader.list_customer_bookings
        await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert calls == [("GET", "bookings")]
    async with session_maker() as db:
        row = await db.scalar(select(Position))
        assert row.next_check_at == NOW + timedelta(hours=1) and row.status == "waiting"
    assert sender.count == 0
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW + timedelta(minutes=59))
    carrier.reader_obj = FakeHistoryReader(batch_id=batch_id)
    # A prolonged outage carries the worker past the closing boundary.
    assert await scheduler.run_due_once(
        session_maker, transports=carrier, now=lambda: ATTEMPTED_AT + timedelta(days=30)
    )
    assert (await reports(session_maker))[0][0][0] == "expired"
    assert sender.count == 0


async def test_original_stop_before_window_and_unattempted_source(session_maker):
    from altegio_bot.campaigns.easyweek_voucher_production import ledger as primary

    batch_id, carrier, sender = await authorize(
        session_maker, slots=[{"state": "delivered"}, {"state": "unsent", "attempted": False, "status": "paid"}]
    )
    await primary.request_stop(session_maker, batch_id=batch_id, requested_by="operator")
    for _ in range(2):
        assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: ATTEMPTED_AT)
    states, sends = await reports(session_maker)
    assert [s for s, _ in states] == ["stopped", "stopped"] and not sends and sender.count == 0


async def test_flags_never_adopt_old_batches_and_pause_a_new_one(session_maker, monkeypatch):
    await seed_ready_batch(session_maker, slots=[{"index": 3, "state": "delivered"}])
    assert not await scheduler.run_due_once(session_maker, now=lambda: NOW)
    _, carrier, sender = await authorize(session_maker)
    monkeypatch.setattr(settings, "easyweek_voucher_followup_scheduler_enabled", False)
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert await reports(session_maker) == ([("waiting", None)], []) and sender.count == 0


async def test_primary_halt_with_another_slot_in_flight_does_not_retire_a_waiting_slot(session_maker):
    batch, carrier, sender = await authorize(
        session_maker, slots=[{"state": "unsent", "attempted": False, "status": "paid"}]
    )
    async with session_maker.begin() as db:
        op = await db.scalar(select(Operation).where(Operation.batch_id == batch))
        op.status, op.finished_at = "running", None
        header = await db.get(Batch, batch)
        header.status, header.halted_reason_code = "halted", "initial_send_in_flight"
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert await reports(session_maker) == ([("waiting", None)], [])
    async with session_maker.begin() as db:
        op = await db.scalar(select(Operation).where(Operation.batch_id == batch))
        op.status, op.finished_at = "interrupted", NOW
    assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert await reports(session_maker) == ([("excluded", scheduler.PRIMARY_NOT_SENT)], [])
    assert sender.count == 0


@pytest.mark.parametrize(
    ("stop", "reason"), [("window", "followup_expired_before_post"), ("flag", scheduler.send_ids.SEND_DISABLED)]
)
async def test_delayed_sender_opening_rechecks_window_and_switches(session_maker, monkeypatch, stop, reason):
    from contextlib import asynccontextmanager

    _, carrier, sender = await authorize(session_maker)
    clock = [ATTEMPTED_AT + timedelta(days=30, seconds=-1)]

    @asynccontextmanager
    async def slow_sender():
        if stop == "window":
            clock[0] += timedelta(seconds=1)
        else:
            monkeypatch.setattr(settings, "easyweek_voucher_followup_scheduler_enabled", False)
        yield sender

    carrier.sender = slow_sender
    await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: clock[0])
    assert sender.count == 0
    async with session_maker() as db:
        send = await db.scalar(select(Send))
        assert (send.status, send.reason_code, send.attempt_count) == ("unknown", reason, 1)


@pytest.mark.parametrize("mismatch", ["foreign_approval", "ambiguous_attempt", "different_attempt_time"])
async def test_only_one_matching_primary_attempt_can_supply_a_scheduled_window(session_maker, mismatch):
    import uuid

    _, carrier, sender = await authorize(session_maker)
    async with session_maker.begin() as db:
        original = (await db.scalars(select(Attempt))).one()
        if mismatch == "foreign_approval":
            original.production_approval_id = None
        elif mismatch == "different_attempt_time":
            original.claimed_at += timedelta(hours=1)
        else:
            db.add(
                Attempt(
                    item_id=original.item_id,
                    intent_uuid=uuid.uuid4(),
                    batch_id=original.batch_id,
                    slot=original.slot,
                    campaign_recipient_id=original.campaign_recipient_id,
                    template_code=original.template_code,
                    meta_template_name=original.meta_template_name,
                    template_language=original.template_language,
                    claimed_at=original.claimed_at,
                    outcome="claimed",
                )
            )
    await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert await reports(session_maker) == ([("unknown", scheduler.AUTH_CHANGED)], [])
    assert sender.count == 0


@pytest.mark.parametrize(
    ("scenario", "expected"),
    [
        ("unchanged", "attempted"),
        ("changed_card_phone", "excluded"),
        ("reassigned", "excluded"),
        ("shared_number", "excluded"),
        ("duplicate_page", "waiting"),
        ("card_missing_phone", "waiting"),
    ],
)
async def test_scheduled_dispatch_proves_current_destination(session_maker, monkeypatch, scenario, expected):
    _, carrier, sender = await authorize(session_maker)
    original, other = person(1), person(2)
    pages = []

    async def list_customers(*, params):
        assert params["phone"] == original["phone"]
        page = params["page"]
        pages.append(page)
        ids = [other] if scenario == "reassigned" else [original]
        if scenario == "shared_number":
            ids.append(other)
        rows = [{"uuid": who["customer_uuid"], "phone": original["phone"]} for who in ids]
        last = 2 if scenario == "duplicate_page" else 1
        return {"data": rows, "meta": {"current_page": page, "last_page": last, "total": last * len(rows)}}

    async def get_customer(customer_uuid):
        assert customer_uuid == original["customer_uuid"]
        if scenario == "card_missing_phone":
            return {"uuid": customer_uuid}
        phone = other["phone"] if scenario == "changed_card_phone" else original["phone"]
        return {"uuid": customer_uuid, "phone": phone}

    monkeypatch.setattr(carrier.reader_obj, "list_customers", list_customers, raising=False)
    monkeypatch.setattr(carrier.reader_obj, "get_customer", get_customer)
    assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    positions, sends = await reports(session_maker)
    assert positions[0][0] == expected
    if expected == "attempted":
        assert sends == [("accepted", 1)]
        assert [call["to_e164"] for call in sender.calls] == [original["phone"]]
    else:
        assert sends == [] and sender.count == 0
    assert pages == ([1, 2] if scenario == "duplicate_page" else [1])
