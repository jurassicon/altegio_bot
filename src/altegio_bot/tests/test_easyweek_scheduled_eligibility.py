"""The scheduled and manual policies at a real row preparation and final guard."""

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime

import httpx
import pytest
import respx
from pydantic import SecretStr
from sqlalchemy import select

from altegio_bot.campaigns.easyweek_voucher_followup import followup_template_contract as template
from altegio_bot.campaigns.easyweek_voucher_followup import preview, scheduled_dispatch
from altegio_bot.campaigns.easyweek_voucher_followup import send_eligibility as checks
from altegio_bot.campaigns.easyweek_voucher_followup.failure_policy import CURRENT_FAILURE_POLICY
from altegio_bot.campaigns.easyweek_voucher_followup.identity import (
    CONSENT_PENDING_INBOUND,
    CONSENT_REFUSED,
    CUSTOMER_REPLIED,
    FUTURE_BOOKING_ACTIVE,
    GROUP_MOVED_OUT_OF_SELECTION,
    STATUS_EVIDENCE_UNPROVEN,
)
from altegio_bot.campaigns.easyweek_voucher_followup.schedule import stop_schedule
from altegio_bot.campaigns.easyweek_voucher_followup.scheduled_failures import (
    FAILURE_EVIDENCE_UNCERTAIN,
    SERIOUS_DELIVERY_FAILURE,
)
from altegio_bot.campaigns.easyweek_voucher_production.delivery_evidence import record_callback_failure
from altegio_bot.models.models import (
    FOLLOWUP_GROUP_DELIVERED,
    FOLLOWUP_GROUP_READ,
    EasyWeekVoucherFollowupSchedule,
    EasyWeekVoucherFollowupScheduleItem,
    EasyWeekVoucherProductionBatchItem,
    EasyWeekVoucherProductionDeliveryReceipt,
)
from altegio_bot.scripts.clone_meta_templates_for_location import MetaTemplateClient
from altegio_bot.settings import settings
from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
    NOW,
    PERIOD_END,
    PERIOD_START,
    SENDER_DIGEST,
    TemplateReader,
    location_map,
    person,
    seed_source_batch,
)
from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
    person_phone,
    person_uuid,
    seed_customer_reply,
    seed_ready_batch,
    status_payload,
)
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize
from altegio_bot.tests.test_easyweek_voucher_followup_preview import FakeHistoryReader, booking
from altegio_bot.whatsapp_consent import apply_inbound_consent


@pytest.fixture(autouse=True)
def synthetic_workspace(monkeypatch):
    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key", SecretStr("k" * 48))
    monkeypatch.setattr(settings, "easyweek_voucher_delivery_hmac_key_id", "test-key-1")
    monkeypatch.setattr(settings, "easyweek_location_map", location_map())
    with respx.mock(assert_all_mocked=True, assert_all_called=False):
        yield


def _contract(*groups):
    return checks.SendContract(
        template_code=template.FOLLOWUP_TEMPLATE_CODE,
        meta_template_name=template.FOLLOWUP_META_TEMPLATE_NAME,
        template_language=template.FOLLOWUP_TEMPLATE_LANGUAGE,
        template_category=template.FOLLOWUP_TEMPLATE_CATEGORY,
        template_parameter_order=template.FOLLOWUP_TEMPLATE_FIELDS,
        template_body_digest=template.body_digest(),
        sender_digest=SENDER_DIGEST,
        selected_groups=groups,
        min_interval_seconds=86400,
        failure_policy_version=CURRENT_FAILURE_POLICY.version,
        scheduled=True,
    )


async def _source(session_maker, *, slots):
    batch_id = await seed_ready_batch(session_maker, slots=slots)
    async with session_maker() as session:
        gate = await preview.batch_gate(session, batch_id=batch_id)
        items = (
            await session.scalars(
                select(EasyWeekVoucherProductionBatchItem)
                .where(EasyWeekVoucherProductionBatchItem.batch_id == batch_id)
                .order_by(EasyWeekVoucherProductionBatchItem.slot)
            )
        ).all()
    return gate, items


async def _prepare(session_maker, *, gate, item, contract, reader=None):
    return await checks.prepare_row(
        session_maker,
        gate=gate,
        source_item_id=item.id,
        contract=contract,
        now=NOW,
        template_reader=TemplateReader(),
        booking_reader=reader or FakeHistoryReader(batch_id=gate.batch_id),
    )


@pytest.mark.parametrize("groups", [(FOLLOWUP_GROUP_DELIVERED,), (FOLLOWUP_GROUP_DELIVERED, FOLLOWUP_GROUP_READ)])
async def test_resolved_thanks_before_the_claim_does_not_veto_either_automatic_filter(session_maker, groups):
    gate, (item,) = await _source(session_maker, slots=[{"state": "delivered"}])
    contract = _contract(*groups)
    expected = await _prepare(session_maker, gate=gate, item=item, contract=contract)
    assert expected.eligible
    guard = checks.claim_time_guard(
        gate=gate, source_item_id=item.id, contract=contract, expected=expected, now=lambda: NOW
    )
    event = await seed_customer_reply(session_maker, pending=True)
    async with session_maker() as session:
        assert (await guard(session)).reason == CONSENT_PENDING_INBOUND
    await apply_inbound_consent(session_maker, event_id=event)
    async with session_maker() as session:
        final = await guard(session)
        assert final.eligible and final.group_code == FOLLOWUP_GROUP_DELIVERED
    legacy = await _prepare(session_maker, gate=gate, item=item, contract=replace(contract, scheduled=False))
    assert not legacy.eligible and legacy.reason == CUSTOMER_REPLIED

    await seed_customer_reply(session_maker, text="СТОП")
    async with session_maker() as session:
        assert (await guard(session)).reason == CONSENT_REFUSED


@pytest.mark.parametrize(
    ("group", "expected"),
    [(FOLLOWUP_GROUP_DELIVERED, GROUP_MOVED_OUT_OF_SELECTION), (FOLLOWUP_GROUP_READ, FUTURE_BOOKING_ACTIVE)],
)
async def test_thanks_grants_neither_group_nor_business_eligibility(session_maker, group, expected):
    gate, (item,) = await _source(session_maker, slots=[{"state": "read"}])
    await seed_customer_reply(session_maker)
    customer = str(person_uuid(1))
    reader = FakeHistoryReader(
        batch_id=gate.batch_id,
        bookings={customer: [booking(index=5, customer_uuid=customer, start=NOW + timedelta(days=1), completed=False)]},
    )
    groups = (
        (FOLLOWUP_GROUP_DELIVERED,)
        if group == FOLLOWUP_GROUP_DELIVERED
        else (FOLLOWUP_GROUP_DELIVERED, FOLLOWUP_GROUP_READ)
    )
    verdict = await _prepare(session_maker, gate=gate, item=item, contract=_contract(*groups), reader=reader)
    assert not verdict.eligible and verdict.reason == expected


@pytest.mark.parametrize("state,foreign_receipt", [("accepted", False), ("delivered", True)])
async def test_thanks_without_matching_positive_receipt_does_not_substitute_for_it(
    session_maker, state, foreign_receipt
):
    gate, (item,) = await _source(session_maker, slots=[{"state": state}])
    if foreign_receipt:
        # Even a signed, durably matched fact cannot authorize a schedule if
        # its frozen details no longer agree with the attempt being checked.
        async with session_maker.begin() as session:
            receipt = (
                await session.scalars(
                    select(EasyWeekVoucherProductionDeliveryReceipt).where(
                        EasyWeekVoucherProductionDeliveryReceipt.item_id == item.id
                    )
                )
            ).one()
            receipt.provider_message_id = "wamid.different-message"
    await seed_customer_reply(session_maker)
    verdict = await _prepare(
        session_maker, gate=gate, item=item, contract=_contract(FOLLOWUP_GROUP_DELIVERED, FOLLOWUP_GROUP_READ)
    )
    assert not verdict.eligible and verdict.unknown and verdict.booking_reads == 0


async def test_signed_read_without_its_source_timestamp_cannot_be_treated_as_unread(session_maker):
    gate, (item,) = await _source(session_maker, slots=[{"state": "read", "read_at": None, "status": "delivered"}])
    verdict = await _prepare(session_maker, gate=gate, item=item, contract=_contract(FOLLOWUP_GROUP_DELIVERED))
    assert verdict.reason == STATUS_EVIDENCE_UNPROVEN and verdict.unknown and not verdict.eligible


@pytest.mark.parametrize(
    ("error_slot", "same_customer", "expected"),
    [(1, True, SERIOUS_DELIVERY_FAILURE), (1, False, None), (2, True, FAILURE_EVIDENCE_UNCERTAIN)],
)
async def test_preceding_failures_must_be_proven_for_the_same_route_and_uuid(
    session_maker, error_slot, same_customer, expected
):
    # Earlier source message for this person (or a different person) failed;
    # the current source message carries a signed read in every case.
    gate, (item,) = await _source(session_maker, slots=[{"state": "read"}])
    previous, _ = await seed_source_batch(
        session_maker,
        slots=[
            {
                "state": "accepted",
                "index": 1 if same_customer else 2,
                "reuse_card": same_customer,
                "booking_uuid": person(25)["booking_uuid"],
            }
        ],
        period_start=PERIOD_START - timedelta(days=31),
        period_end=PERIOD_END - timedelta(days=31),
    )
    async with session_maker.begin() as session:
        target = await session.scalar(
            select(EasyWeekVoucherProductionBatchItem).where(
                EasyWeekVoucherProductionBatchItem.batch_id == (previous if error_slot == 1 else gate.batch_id)
            )
        )
        payload = status_payload(
            provider_message_id=target.provider_message_id,
            kind="failed",
            recipient_phone=person_phone(1 if same_customer else 2),
            error_code=131026,
        )
        await record_callback_failure(session, status=payload, signature_verified=True, observed_at=NOW)
    verdict = await _prepare(
        session_maker, gate=gate, item=item, contract=_contract(FOLLOWUP_GROUP_DELIVERED, FOLLOWUP_GROUP_READ)
    )
    assert verdict.reason == expected and verdict.eligible == (expected is None)
    assert verdict.unknown == (expected == FAILURE_EVIDENCE_UNCERTAIN)


@pytest.mark.parametrize("header", ["10800", "http-date", None])
async def test_real_meta_listing_429_cannot_repeat_before_retry_after(session_maker, monkeypatch, header):
    for name in ("send", "executor", "scheduler"):
        monkeypatch.setattr(settings, f"easyweek_voucher_followup_{name}_enabled", True)
    _, carrier, sender = await authorize(session_maker)
    requests = []
    if header == "http-date":
        header = format_datetime(datetime.now(UTC) + timedelta(hours=3), usegmt=True)

    def throttled(request):
        requests.append(request.method)
        return httpx.Response(429, headers={"Retry-After": header} if header else {}, json={"error": {"code": 17}})

    async with MetaTemplateClient(
        token="test",
        waba_id="synthetic",
        graph_url="https://graph.facebook.com",
        api_version="v19.0",
        timeout_seconds=1,
        transport=httpx.MockTransport(throttled),
    ) as client:
        carrier.templates_obj = client
        assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
        async with session_maker() as session:
            item = (await session.scalars(select(EasyWeekVoucherFollowupScheduleItem))).one()
            if header:
                assert item.status == "waiting" and item.next_check_at >= NOW + timedelta(hours=2, minutes=59)
            else:
                assert item.status == "unknown"
        assert not await scheduled_dispatch.run_due_once(
            session_maker, transports=carrier, now=lambda: NOW + timedelta(hours=2)
        )
        assert requests == ["GET"] and sender.count == 0


async def test_route_cooldown_survives_restart_and_source_window_expiry(session_maker, monkeypatch):
    for name in ("send", "executor", "scheduler"):
        monkeypatch.setattr(settings, f"easyweek_voucher_followup_{name}_enabled", True)
    slots = [
        {"state": "delivered", "attempted_at": NOW - timedelta(days=2) + timedelta(minutes=1)},
        {"state": "delivered", "attempted_at": NOW - timedelta(days=1)},
    ]
    _, carrier, sender = await authorize(session_maker, slots=slots, end=2)
    entered, release = asyncio.Event(), asyncio.Event()
    calls = []

    async def throttled(request):
        calls.append(request.method)
        entered.set()
        await release.wait()
        return httpx.Response(429, headers={"Retry-After": "10800"}, json={"error": {"code": 17}})

    async with MetaTemplateClient(
        token="test",
        waba_id="synthetic",
        graph_url="https://graph.facebook.com",
        api_version="v19.0",
        timeout_seconds=1,
        transport=httpx.MockTransport(throttled),
    ) as client:
        carrier.templates_obj = client
        first = asyncio.create_task(scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW))
        try:
            await asyncio.wait_for(entered.wait(), timeout=3)
            assert not await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
        finally:
            release.set()
            assert await first

        # A new worker sees the pause in PostgreSQL. The first source window
        # still expires on time and no longer holds a checking lease.
        for _ in range(2):
            assert await scheduled_dispatch.run_due_once(
                session_maker, transports=carrier, now=lambda: NOW + timedelta(minutes=2)
            )
        assert not await scheduled_dispatch.run_due_once(
            session_maker, transports=carrier, now=lambda: NOW + timedelta(hours=2)
        )
        async with session_maker() as session:
            assert await session.scalar(select(EasyWeekVoucherFollowupSchedule.cooldown_until)) == NOW + timedelta(
                hours=3
            )
            positions = list(
                await session.scalars(
                    select(EasyWeekVoucherFollowupScheduleItem).order_by(EasyWeekVoucherFollowupScheduleItem.id)
                )
            )
            assert [row.status for row in positions] == ["expired", "waiting"]
            assert positions[1].next_check_at == NOW + timedelta(hours=3)
            assert positions[1].reason_code == scheduled_dispatch.PROVIDER_PAUSE
        assert calls == ["GET"] and sender.count == 0


async def test_stopping_original_schedule_preserves_provider_pause_for_other_schedules(session_maker, monkeypatch):
    for name in ("send", "executor", "scheduler"):
        monkeypatch.setattr(settings, f"easyweek_voucher_followup_{name}_enabled", True)
    original, carrier, sender = await authorize(session_maker)
    _, other_carrier, other_sender = await authorize(session_maker, slots=[{"state": "delivered", "index": 3}])
    async with session_maker() as session:
        rule = await session.scalar(
            select(EasyWeekVoucherFollowupSchedule.id).where(
                EasyWeekVoucherFollowupSchedule.source_batch_id == original
            )
        )
    calls = []

    async def throttled(request):
        calls.append(request.method)
        assert await stop_schedule(session_maker, batch_id=original, schedule_id=rule, principal="ops")
        return httpx.Response(429, headers={"Retry-After": "9" * 200}, json={"error": {"code": 17}})

    async with MetaTemplateClient(
        token="test",
        waba_id="synthetic",
        graph_url="https://graph.facebook.com",
        api_version="v19.0",
        timeout_seconds=1,
        transport=httpx.MockTransport(throttled),
    ) as client:
        carrier.templates_obj = other_carrier.templates_obj = client
        assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
        assert await scheduled_dispatch.run_due_once(session_maker, transports=other_carrier, now=lambda: NOW)
        async with session_maker() as session:
            positions = list(
                await session.scalars(
                    select(EasyWeekVoucherFollowupScheduleItem).order_by(EasyWeekVoucherFollowupScheduleItem.id)
                )
            )
            assert [row.status for row in positions] == ["stopped", "waiting"]
            assert positions[1].reason_code == scheduled_dispatch.PROVIDER_PAUSE
            assert (await session.get(EasyWeekVoucherFollowupSchedule, rule)).cooldown_until.year == 9999
        assert calls == ["GET"] and sender.count == other_sender.count == 0
