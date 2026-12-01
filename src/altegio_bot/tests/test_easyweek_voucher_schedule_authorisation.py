"""Primary DELIVER and the durable authorization for an optional scheduled follow-up."""

from __future__ import annotations

from datetime import timedelta

import pytest
from sqlalchemy import func, select

from altegio_bot.campaigns.easyweek_voucher_followup import failure_policy, scheduled_dispatch
from altegio_bot.campaigns.easyweek_voucher_followup import followup_template_contract as message
from altegio_bot.campaigns.easyweek_voucher_followup import schedule as schedule_policy
from altegio_bot.campaigns.easyweek_voucher_followup import schedule_authorisation as scheduling
from altegio_bot.campaigns.easyweek_voucher_production import delivery_evidence, dispatch, ledger, operations
from altegio_bot.models.models import (
    CampaignRecipient,
    Client,
    EasyWeekVoucherFollowupSchedule,
    EasyWeekVoucherFollowupScheduleItem,
    EasyWeekVoucherProductionApproval,
    EasyWeekVoucherProductionBatchItem,
    EasyWeekVoucherProductionOperation,
    MessageTemplate,
)
from altegio_bot.settings import settings
from altegio_bot.tests.easyweek_voucher_10eur_fixtures import CONFIRM_URL, PLAN_URL, ui_execute
from altegio_bot.tests.easyweek_voucher_followup_fixtures import location_map
from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import (
    CountingSender,
    StubTransports,
    seed_customer_reply,
    status_payload,
)
from altegio_bot.tests.easyweek_voucher_production_fixtures import PHONES, SENDER_PHONE_NUMBER_ID, FakeSender
from altegio_bot.tests.test_easyweek_voucher_10eur_lifecycle import prepared
from altegio_bot.tests.test_easyweek_voucher_followup_preview import FakeHistoryReader, booking
from altegio_bot.utils import utcnow


async def prepare_delivery(session_maker, transports, monkeypatch, *, count=2):
    req, reader, _ = await prepared(session_maker, paid=True, count=count)
    transports.use(reader=reader)
    async with session_maker.begin() as db:
        # The primary test fixture accepts operator-selected recipients that do
        # not yet have a UUID-bound local card. The automatic-send success case
        # models normal synchronized cards: both the exact UUID and phone agree.
        recipients = await db.scalars(
            select(CampaignRecipient).where(CampaignRecipient.campaign_run_id == req.preview_run_id)
        )
        for recipient in recipients:
            card = await db.get(Client, recipient.client_id)
            card.easyweek_customer_uuid = recipient.easyweek_customer_uuid
        db.add(
            MessageTemplate(
                provider="easyweek",
                company_id=req.company_id,
                code=message.FOLLOWUP_TEMPLATE_CODE,
                language=message.FOLLOWUP_TEMPLATE_LANGUAGE,
                body=message.FOLLOWUP_TEMPLATE_BODY,
                meta_template_name=message.FOLLOWUP_META_TEMPLATE_NAME,
                is_active=True,
            )
        )
    for flag in ("scheduler", "executor", "send"):
        monkeypatch.setattr(settings, f"easyweek_voucher_followup_{flag}_enabled", True)
    return {"stage": "deliver", "preview_run_id": req.preview_run_id, "batch_id": req.batch_id}


async def test_primary_confirmation_atomically_binds_the_specific_schedule_and_source_slots(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    payload = await prepare_delivery(session_maker, transports, monkeypatch)
    mode = "delivered_unread_or_read"
    payload["schedule"] = {"audience_mode": mode, "start_days": 7, "end_days": 10}
    result = await ui_client.post(PLAN_URL, json=payload)
    assert result.status_code == 200, result.text
    approval = result.json()["approval"]
    offer = approval["scheduled_followup"]
    assert offer["template_example"] == message.safe_example()
    assert offer["audience_mode"] == mode
    assert offer["authorized_count"] == 2

    confirmation = {"approval_id": approval["approval_id"], "confirmed_count": 2, "confirmed_amount_minor": 0}
    other_selection = dict(payload, schedule={**payload["schedule"], "audience_mode": "delivered_unread"})
    other_offer = (await ui_client.post(PLAN_URL, json=other_selection)).json()["approval"]["scheduled_followup"]
    for wrong in (None, other_offer["confirmation_digest"]):
        result = await ui_client.post(CONFIRM_URL, json={**confirmation, "confirmed_followup_digest": wrong})
        assert result.status_code == 409
        assert result.json()["reasons"] == [scheduling.UNCONFIRMED]
    confirmation["confirmed_followup_digest"] = offer["confirmation_digest"]
    monkeypatch.setattr(settings, "easyweek_voucher_followup_scheduler_enabled", False)
    refused = await ui_client.post(CONFIRM_URL, json=confirmation)
    assert refused.status_code == 409
    assert refused.json()["reasons"] == [scheduling.DISABLED]
    async with session_maker() as db:
        assert await db.scalar(select(func.count()).select_from(EasyWeekVoucherFollowupSchedule)) == 0
        assert await db.scalar(select(func.count()).select_from(EasyWeekVoucherProductionOperation)) == 0
        assert (await db.get(EasyWeekVoucherProductionApproval, approval["approval_id"])).consumed_at is None

    monkeypatch.setattr(settings, "easyweek_voucher_followup_scheduler_enabled", True)
    for created in (True, False):
        if not created:
            # Reading the outcome of the exact successful click after closure
            # must not require a new permission or queue anything.
            for flag in ("scheduler", "executor", "send"):
                monkeypatch.setattr(settings, f"easyweek_voucher_followup_{flag}_enabled", False)
        result = await ui_client.post(CONFIRM_URL, json=confirmation)
        assert result.status_code == 200, result.text
        assert result.json()["created"] is created
    async with session_maker() as db:
        schedule = (await db.scalars(select(EasyWeekVoucherFollowupSchedule))).one()
        assert schedule.production_approval_id == approval["approval_id"]
        assert (schedule.authorized_count, schedule.audience_mode, schedule.start_days, schedule.end_days) == (
            2,
            mode,
            7,
            10,
        )
        ids = (await db.scalars(select(EasyWeekVoucherFollowupScheduleItem.source_item_id))).all()
        assert len(set(ids)) == 2
        for item_id in ids:
            assert not await scheduling.authorizes_item(db, schedule, item_id)
        assert not await scheduling.authorizes_item(db, schedule, max(ids) + 1)


async def test_disabled_or_wrong_stage_or_invalid_schedule_cannot_create_an_offer(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    payload = await prepare_delivery(session_maker, transports, monkeypatch, count=1)
    valid = {"audience_mode": "delivered_unread", "start_days": 1, "end_days": 2}
    for bad in (
        {**valid, "audience_mode": "confirmed_failure"},
        {**valid, "start_days": 0},
        {**valid, "start_days": 2},
        {**valid, "end_days": 366},
        {**valid, "end_days": True},
        {**valid, "source_item_ids": [1]},
    ):
        response = await ui_client.post(PLAN_URL, json={**payload, "schedule": bad})
        assert response.status_code == 422
    wrong_stage = await ui_client.post(PLAN_URL, json={**payload, "stage": "pay", "schedule": valid})
    assert wrong_stage.status_code == 409
    assert wrong_stage.json()["reasons"] == [scheduling.INVALID_SOURCE]
    monkeypatch.setattr(settings, "easyweek_voucher_followup_scheduler_enabled", False)
    closed = await ui_client.post(PLAN_URL, json={**payload, "schedule": valid})
    assert closed.status_code == 409
    async with session_maker() as db:
        assert await db.scalar(select(func.count()).select_from(EasyWeekVoucherProductionApproval)) == 0
    ordinary = await ui_client.post(PLAN_URL, json=payload)
    assert ordinary.status_code == 200, ordinary.text
    assert ordinary.json()["approval"]["scheduled_followup"] is None


async def confirm_delivery(ui_client, payload):
    offer = await ui_client.post(PLAN_URL, json=payload)
    assert offer.status_code == 200, offer.text
    approval = offer.json()["approval"]
    rule = approval["scheduled_followup"]
    data = {
        "approval_id": approval["approval_id"],
        "confirmed_count": approval["stage_target_count"],
        "confirmed_amount_minor": approval["stage_amount_minor"],
        "confirmed_followup_digest": rule["confirmation_digest"] if rule else None,
    }
    result = await ui_client.post(CONFIRM_URL, json=data)
    assert result.status_code == 200 and result.json()["created"], result.text
    return approval["approval_id"]


async def record_delivery(session_maker, primary, transports):
    transports.use(reader=transports.reader_obj, sender=primary)
    operation = await ui_execute(session_maker)
    assert operation is not None and operation.status == "completed", operation
    assert primary.calls == 1
    async with session_maker() as db:
        return (await db.scalars(select(EasyWeekVoucherProductionBatchItem))).one()


@pytest.mark.parametrize(
    ("mode", "change", "expected", "reason"),
    [
        ("delivered_unread", None, "attempted", None),
        ("delivered_unread_or_read", None, "attempted", None),
        ("delivered_unread", "stop", "excluded", "followup_consent_refused"),
        ("delivered_unread_or_read", "booking", "excluded", "followup_future_booking_active"),
        ("delivered_unread", "unsigned", "waiting", "followup_status_evidence_unproven"),
        ("delivered_unread", "schedule_policy_at_lease", "unknown", scheduled_dispatch.AUTH_CHANGED),
        ("delivered_unread", "failure_policy_at_lease", "unknown", scheduled_dispatch.AUTH_CHANGED),
        ("delivered_unread", "schedule_policy_at_claim", "unknown", scheduled_dispatch.AUTH_CHANGED),
        ("delivered_unread", "failure_policy_at_claim", "unknown", scheduled_dispatch.AUTH_CHANGED),
    ],
)
async def test_ops_deliver_and_due_worker_recheck_after_danke(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
    monkeypatch,
    mode,
    change,
    expected,
    reason,
):
    payload = await prepare_delivery(session_maker, transports, monkeypatch, count=1)
    monkeypatch.setattr(settings, "easyweek_location_map", location_map())
    await confirm_delivery(ui_client, {**payload, "schedule": {"audience_mode": mode, "start_days": 2, "end_days": 4}})
    item = await record_delivery(session_maker, FakeSender(), transports)
    kind = "read" if mode == "delivered_unread_or_read" else "delivered"
    anchor = item.send_attempted_at
    status = status_payload(
        provider_message_id=item.provider_message_id,
        kind=kind,
        phone_number_id=SENDER_PHONE_NUMBER_ID,
        recipient_phone=PHONES[0],
        event_at=anchor + timedelta(seconds=5),
    )
    async with session_maker.begin() as db:
        assert (
            await ledger.apply_webhook_transition(db, provider_message_id=item.provider_message_id, status=kind)
        ).applied
        receipt = await delivery_evidence.record_status_receipt(
            db, status=status, kind=kind, signature_verified=change != "unsigned"
        )
        assert receipt.stored == (change != "unsigned")
    await seed_customer_reply(
        session_maker,
        phone=PHONES[0],
        sender_id=SENDER_PHONE_NUMBER_ID,
        text="Danke für den Gutschein",
        now=anchor + timedelta(days=1),
    )
    sender = CountingSender()
    if change == "stop":
        await seed_customer_reply(
            session_maker,
            phone=PHONES[0],
            sender_id=SENDER_PHONE_NUMBER_ID,
            text="STOP",
            now=anchor + timedelta(days=2),
        )
    bookings = {}
    if change == "booking":
        customer = str(item.easyweek_customer_uuid)
        bookings[customer] = [
            booking(customer_uuid=customer, index=1, start=anchor + timedelta(days=5), completed=False)
        ]
    history = FakeHistoryReader(bookings=bookings)
    monkeypatch.setattr(transports.reader_obj, "list_customer_bookings", history.list_customer_bookings)
    followup = StubTransports(reader=transports.reader_obj, sender=sender)

    def change_policy():
        if change.startswith("schedule_policy"):
            monkeypatch.setattr(schedule_policy, "SCHEDULE_POLICY_VERSION", "scheduled-v2")
        else:
            monkeypatch.setattr(failure_policy, "CURRENT_FAILURE_POLICY", failure_policy.FailurePolicy("v2"))

    if change and change.endswith("_at_lease"):
        change_policy()
    if change and change.endswith("_at_claim"):
        prepare_row = scheduled_dispatch.send_eligibility.prepare_row

        async def policy_changed_during_external_reads(*args, **kwargs):
            verdict = await prepare_row(*args, **kwargs)
            assert verdict.eligible
            change_policy()
            return verdict

        monkeypatch.setattr(scheduled_dispatch.send_eligibility, "prepare_row", policy_changed_during_external_reads)
    assert await scheduled_dispatch.run_due_once(
        session_maker, transports=followup, now=lambda: anchor + timedelta(days=3)
    )
    async with session_maker() as db:
        slot = (await db.scalars(select(EasyWeekVoucherFollowupScheduleItem))).one()
        assert (slot.status, slot.reason_code) == (expected, reason)
    expected_posts = int(expected == "attempted")
    assert sender.count == expected_posts
    if expected_posts:
        assert sender.calls[0]["template_name"] == message.FOLLOWUP_META_TEMPLATE_NAME
    assert not await scheduled_dispatch.run_due_once(
        session_maker, transports=followup, now=lambda: anchor + timedelta(days=3)
    )
    assert sender.count == expected_posts


async def test_later_primary_deliver_cannot_activate_a_different_expired_approval(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    payload = await prepare_delivery(session_maker, transports, monkeypatch, count=1)
    await confirm_delivery(
        ui_client, {**payload, "schedule": {"audience_mode": "delivered_unread", "start_days": 2, "end_days": 4}}
    )
    operation = await operations.claim_next_operation(session_maker, owner="test-expiry")
    expired = await dispatch.execute_operation(
        session_maker, operation=operation, owner="test-expiry", now=utcnow() + timedelta(days=1), transports=transports
    )
    assert expired.status == "expired"
    await confirm_delivery(ui_client, payload)
    item = await record_delivery(session_maker, FakeSender(), transports)
    async with session_maker() as db:
        schedule = (await db.scalars(select(EasyWeekVoucherFollowupSchedule))).one()
        assert not await scheduling.authorizes_item(db, schedule, item.id)
        report = (await schedule_policy.schedule_reports(db, batch_id=item.batch_id))[0]
        assert report["rows"][0]["opens_at"] is None
        assert report["rows"][0]["closes_at"] is None
    sender = CountingSender()
    progress = await scheduled_dispatch.run_due_once(
        session_maker,
        transports=StubTransports(reader=transports.reader_obj, sender=sender),
        now=lambda: item.send_attempted_at + timedelta(seconds=1),
    )
    assert progress and sender.count == 0
    async with session_maker() as db:
        (report,) = await schedule_policy.schedule_reports(db, batch_id=item.batch_id)
        (row,) = report["rows"]
        assert (row["status"], row["reason_code"]) == ("unknown", scheduled_dispatch.AUTH_CHANGED)
