"""Primary DELIVER and the durable authorization for an optional scheduled follow-up."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import func, select, text, update

from altegio_bot.campaigns.easyweek_voucher_followup import (
    failure_policy,
    schedule_cooldown,
    scheduled_dispatch,
    send_identity,
)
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
    EasyWeekVoucherProductionBatch,
    EasyWeekVoucherProductionBatchItem,
    EasyWeekVoucherProductionOperation,
    MessageTemplate,
)
from altegio_bot.ops import voucher_followup as followup_ops
from altegio_bot.settings import settings
from altegio_bot.tests.easyweek_voucher_10eur_fixtures import CONFIRM_URL, PLAN_URL, ui_execute
from altegio_bot.tests.easyweek_voucher_followup_fixtures import TemplateReader, location_map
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


def _confirmation(approval):
    rule = approval["scheduled_followup"]
    return {
        "approval_id": approval["approval_id"],
        "confirmed_count": approval["stage_target_count"],
        "confirmed_amount_minor": approval["stage_amount_minor"],
        "confirmed_followup_digest": rule["confirmation_digest"] if rule else None,
    }


async def confirm_delivery(ui_client, payload):
    offer = await ui_client.post(PLAN_URL, json=payload)
    assert offer.status_code == 200, offer.text
    approval = offer.json()["approval"]
    result = await ui_client.post(CONFIRM_URL, json=_confirmation(approval))
    assert result.status_code == 200 and result.json()["created"], result.text
    return approval["approval_id"]


async def record_delivery(session_maker, primary, transports):
    transports.use(reader=transports.reader_obj, sender=primary)
    operation = await ui_execute(session_maker)
    assert operation is not None and operation.status == "completed", operation
    assert primary.calls == 1
    async with session_maker() as db:
        return (await db.scalars(select(EasyWeekVoucherProductionBatchItem))).one()


async def record_primary_status(session_maker, item, kind, *, signed=True):
    status = status_payload(
        provider_message_id=item.provider_message_id,
        kind=kind,
        phone_number_id=SENDER_PHONE_NUMBER_ID,
        recipient_phone=PHONES[item.slot - 1],
        event_at=item.send_attempted_at + timedelta(seconds=5),
    )
    async with session_maker.begin() as db:
        assert (
            await ledger.apply_webhook_transition(db, provider_message_id=item.provider_message_id, status=kind)
        ).applied
        receipt = await delivery_evidence.record_status_receipt(db, status=status, kind=kind, signature_verified=signed)
        assert receipt.stored == signed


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
    await record_primary_status(session_maker, item, kind, signed=change != "unsigned")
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
        async with session_maker() as db:
            (sent,) = await schedule_policy.schedule_reports(db, batch_id=item.batch_id)
        assert await schedule_policy.stop_schedule(
            session_maker, batch_id=item.batch_id, schedule_id=sent["id"], principal="ops"
        )
        async with session_maker() as db:
            (stopped,) = await schedule_policy.schedule_reports(db, batch_id=item.batch_id)
        assert stopped["rows"] == sent["rows"]
        assert stopped["attempts"] == 1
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


async def _expire_primary(session_maker, transports):
    operation = await operations.claim_next_operation(session_maker, owner="test-expiry")
    result = await dispatch.execute_operation(
        session_maker, operation=operation, owner="test-expiry", now=utcnow() + timedelta(days=1), transports=transports
    )
    assert result.status == "expired"


@pytest.mark.parametrize("old_worker_resolved", [False, True])
async def test_expired_unsent_primary_requires_fresh_permission_and_competing_confirms_choose_one(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
    monkeypatch,
    old_worker_resolved,
):
    payload = await prepare_delivery(session_maker, transports, monkeypatch, count=1)
    original = {**payload, "schedule": {"audience_mode": "delivered_unread", "start_days": 2, "end_days": 4}}
    first_approval = await confirm_delivery(ui_client, original)
    await _expire_primary(session_maker, transports)
    if old_worker_resolved:
        assert await scheduled_dispatch.run_due_once(session_maker, transports=transports)
    replacement = {**payload, "schedule": {"audience_mode": "delivered_unread_or_read", "start_days": 3, "end_days": 5}}
    offers = [await ui_client.post(PLAN_URL, json=replacement) for _ in range(2)]
    assert [offer.status_code for offer in offers] == [200, 200]
    answers = await asyncio.gather(
        *(ui_client.post(CONFIRM_URL, json=_confirmation(offer.json()["approval"])) for offer in offers)
    )
    assert sorted(response.status_code for response in answers) == [200, 409]
    winner = next(
        offer.json()["approval"]["approval_id"] for offer, answer in zip(offers, answers) if answer.status_code == 200
    )
    item = await record_delivery(session_maker, FakeSender(), transports)
    async with session_maker() as db:
        old, new = (
            await db.scalars(select(EasyWeekVoucherFollowupSchedule).order_by(EasyWeekVoucherFollowupSchedule.id))
        ).all()
        assert (old.production_approval_id, new.production_approval_id) == (first_approval, winner)
        assert not await scheduling.authorizes_item(db, old, item.id)
        assert await scheduling.authorizes_item(db, new, item.id)
        prior, current = await schedule_policy.schedule_reports(db, batch_id=payload["batch_id"])
        assert prior["rows"][0]["opens_at"] is None
        assert prior["rows"][0]["reason_code"] == scheduled_dispatch.PRIMARY_NOT_SENT
        assert current["rows"][0]["opens_at"] is not None
        assert prior["attempts"] == current["attempts"] == 0
    # Even after a new explicit opt-in, stopping a schedule covering this
    # original voucher protects that slot before its follow-up window opens.
    monkeypatch.setattr(followup_ops, "SessionLocal", session_maker)
    prove_template = followup_ops.preview_module.prove_meta_followup_template

    async def template_proof():
        return await prove_template(TemplateReader())

    monkeypatch.setattr(followup_ops.preview_module, "prove_meta_followup_template", template_proof)
    base = f"/ops/voucher-mailings/{item.batch_id}/followup"
    with monkeypatch.context() as disabled:
        for flag in ("scheduler", "executor", "send"):
            disabled.setattr(settings, f"easyweek_voucher_followup_{flag}_enabled", False)
        assert (await ui_client.post(f"{base}/schedules/{old.id}/stop")).status_code == 200
        status = await ui_client.get(base + "/status")
        assert status.status_code == 200
        prior, current = status.json()["schedules"]
        assert prior["rows"][0]["reason_code"] == scheduled_dispatch.PRIMARY_NOT_SENT
        assert current["stopped_at"] is None
        assert current["counters"] == {"stopped": 1}
        assert current["rows"][0]["reason_code"] == send_identity.TERMINALLY_STOPPED
        assert current["attempts"] == 0
        page = await ui_client.get(base)
        assert page.status_code == 200
        assert "Остановлено: 1" in page.text and "Ожидает: 1" not in page.text
    assert not await scheduled_dispatch.run_due_once(
        session_maker, transports=transports, now=lambda: item.send_attempted_at + timedelta(days=3)
    )
    async with session_maker() as db:
        prior, current = await schedule_policy.schedule_reports(db, batch_id=payload["batch_id"])
        assert prior["rows"][0]["reason_code"] == scheduled_dispatch.PRIMARY_NOT_SENT
        assert (current["rows"][0]["status"], current["rows"][0]["reason_code"]) == (
            "stopped",
            send_identity.TERMINALLY_STOPPED,
        )
        assert current["attempts"] == 0


async def _record_legacy_stop(session_maker, batch_id, schedule_id, *, at=None):
    # Older APIs took the same batch lock but closed only their own pending slots.
    moment = at or utcnow()
    async with session_maker.begin() as db:
        await db.get(EasyWeekVoucherProductionBatch, batch_id, with_for_update=True)
        old = await db.get(EasyWeekVoucherFollowupSchedule, schedule_id, with_for_update=True)
        assert old.stopped_at is None
        old.stopped_at, old.stopped_by = moment, "ops"
        await db.execute(
            update(EasyWeekVoucherFollowupScheduleItem)
            .where(
                EasyWeekVoucherFollowupScheduleItem.schedule_id == schedule_id,
                EasyWeekVoucherFollowupScheduleItem.status.in_(("waiting", "checking")),
            )
            .values(
                status="stopped",
                reason_code="schedule_stopped",
                checked_at=moment,
                next_check_at=None,
                lease_token=None,
            )
        )


@pytest.mark.parametrize("stop_case", ["current_api", "legacy_during_read", "legacy_before_restart"])
async def test_stopping_overlapping_schedule_preserves_the_original_decision(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
    monkeypatch,
    stop_case,
):
    payload = await prepare_delivery(session_maker, transports, monkeypatch, count=1)
    monkeypatch.setattr(settings, "easyweek_location_map", location_map())
    payload["schedule"] = {"audience_mode": "delivered_unread", "start_days": 2, "end_days": 5}
    await confirm_delivery(ui_client, payload)
    await _expire_primary(session_maker, transports)
    await confirm_delivery(ui_client, payload)
    item = await record_delivery(session_maker, FakeSender(), transports)
    await record_primary_status(session_maker, item, "delivered")

    customer = str(item.easyweek_customer_uuid)
    anchor = item.send_attempted_at
    future = booking(customer_uuid=customer, index=1, start=anchor + timedelta(days=8), completed=False)
    history = FakeHistoryReader(bookings={customer: [future]})
    reading, resume = asyncio.Event(), asyncio.Event()

    async def delayed_history(*args, **kwargs):
        reading.set()
        await resume.wait()
        return await history.list_customer_bookings(*args, **kwargs)

    monkeypatch.setattr(transports.reader_obj, "list_customer_bookings", delayed_history)
    monkeypatch.setattr(followup_ops, "SessionLocal", session_maker)
    sender = CountingSender()
    followup = StubTransports(reader=transports.reader_obj, sender=sender)
    base = f"/ops/voucher-mailings/{item.batch_id}/followup"

    async def status():
        response = await ui_client.get(base + "/status", headers={"X-Ops-Schedule-View": "1"})
        assert response.status_code == 200
        return response.json()

    prior, current = (await status())["schedules"]
    assert prior["rows"][0]["reason_code"] == scheduled_dispatch.PRIMARY_NOT_SENT

    async def stop():
        if stop_case == "current_api":
            assert (await ui_client.post(f"{base}/schedules/{prior['id']}/stop")).status_code == 200
            return
        await _record_legacy_stop(session_maker, item.batch_id, prior["id"])

    async def tick():
        return await scheduled_dispatch.run_due_once(
            session_maker, transports=followup, now=lambda: anchor + timedelta(days=3)
        )

    if stop_case == "legacy_before_restart":
        await stop()
        stopped = await status()
        async with asyncio.timeout(15):
            assert await tick()
        assert not reading.is_set()
    else:
        async with asyncio.timeout(15), asyncio.TaskGroup() as tasks:
            worker = tasks.create_task(tick())
            await reading.wait()
            assert (await status())["schedules"][1]["counters"] == {"checking": 1}
            await stop()
            stopped = await status()
            resume.set()
        assert worker.result()
    finished = await status()
    assert finished["schedules"] == stopped["schedules"]
    assert finished["schedules_html"] == stopped["schedules_html"]
    prior_after, current_after = finished["schedules"]
    assert prior_after["rows"] == prior["rows"]
    assert current_after["counters"] == {"stopped": 1}
    assert current_after["rows"][0]["reason_code"] == send_identity.TERMINALLY_STOPPED
    original_stop = datetime.fromisoformat(prior_after["stopped_at"])
    assert datetime.fromisoformat(current_after["rows"][0]["checked_at"]) == original_stop
    async with session_maker() as db:
        position = (
            await db.scalars(
                select(EasyWeekVoucherFollowupScheduleItem).where(
                    EasyWeekVoucherFollowupScheduleItem.schedule_id == current["id"]
                )
            )
        ).one()
        assert (position.status, position.reason_code, position.checked_at) == (
            "stopped",
            send_identity.TERMINALLY_STOPPED,
            original_stop,
        )
        assert position.lease_token is None and position.next_check_at is None
    assert "По этому получателю сохранена окончательная остановка" in finished["schedules_html"]
    assert current_after["attempts"] == sender.count == 0


async def test_new_primary_schedule_cannot_reopen_a_terminal_schedule_stop(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    payload = await prepare_delivery(session_maker, transports, monkeypatch, count=1)
    payload["schedule"] = {"audience_mode": "delivered_unread", "start_days": 2, "end_days": 4}
    await confirm_delivery(ui_client, payload)
    await _expire_primary(session_maker, transports)
    # A different operator may already be holding a fresh offer when STOP is clicked.
    offer = await ui_client.post(PLAN_URL, json=payload)
    assert offer.status_code == 200, offer.text
    async with session_maker() as db:
        schedule_id = await db.scalar(select(EasyWeekVoucherFollowupSchedule.id))
    assert await schedule_policy.stop_schedule(
        session_maker, batch_id=payload["batch_id"], schedule_id=schedule_id, principal="ops"
    )
    answer = await ui_client.post(CONFIRM_URL, json=_confirmation(offer.json()["approval"]))
    assert answer.status_code == 409
    assert (await ui_client.post(PLAN_URL, json=payload)).status_code == 409
    async with session_maker() as db:
        assert await db.scalar(select(func.count()).select_from(EasyWeekVoucherFollowupSchedule)) == 1


async def _authorize_suffix_after_partial_delivery(session_maker, ui_client, transports, monkeypatch):
    payload = await prepare_delivery(session_maker, transports, monkeypatch, count=2)
    payload["schedule"] = {"audience_mode": "delivered_unread", "start_days": 2, "end_days": 4}
    await confirm_delivery(ui_client, payload)
    sender = FakeSender()
    transports.use(reader=transports.reader_obj, sender=sender)
    real_claim = ledger.claim_send

    async def stop_process_at_second_position(*args, **kwargs):
        if kwargs["slot"] == 2:
            raise asyncio.CancelledError
        return await real_claim(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(ledger, "claim_send", stop_process_at_second_position)
        with pytest.raises(asyncio.CancelledError):
            await ui_execute(session_maker)
    assert sender.calls == 1
    interrupted = await operations.interrupt_abandoned(session_maker, include_all_running=True)
    assert len(interrupted) == 1 and interrupted[0].status == "interrupted"
    offer = await ui_client.post(PLAN_URL, json=payload)
    assert offer.status_code == 200, offer.text
    approval = offer.json()["approval"]
    assert approval["scheduled_followup"]["authorized_count"] == 1
    assert (await ui_client.post(CONFIRM_URL, json=_confirmation(approval))).status_code == 200
    return payload, sender


async def test_new_primary_after_partial_delivery_can_authorize_only_the_unattempted_suffix(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    payload, sender = await _authorize_suffix_after_partial_delivery(session_maker, ui_client, transports, monkeypatch)
    assert (await ui_execute(session_maker)).status == "completed"
    assert sender.calls == 2
    async with session_maker() as db:
        first, second = await schedule_policy.schedule_reports(db, batch_id=payload["batch_id"])
        assert [row["slot"] for row in first["rows"]] == [1, 2]
        assert [row["slot"] for row in second["rows"]] == [2]
        assert first["rows"][0]["opens_at"] and first["rows"][1]["opens_at"] is None
        assert second["rows"][0]["opens_at"]
    assert await schedule_policy.stop_schedule(
        session_maker, batch_id=payload["batch_id"], schedule_id=second["id"], principal="ops"
    )
    async with session_maker() as db:
        first_after, second_after = await schedule_policy.schedule_reports(db, batch_id=payload["batch_id"])
    assert first_after == first
    assert first_after["rows"][0]["status"] == "waiting"
    assert second_after["counters"] == {"stopped": 1}


@pytest.mark.parametrize("second_api", ["current", "legacy"])
async def test_repeated_stop_preserves_the_first_decision_for_each_source(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
    monkeypatch,
    second_api,
):
    payload, _ = await _authorize_suffix_after_partial_delivery(session_maker, ui_client, transports, monkeypatch)
    # The second and third approvals cover only slot 2. The first still owns slot 1.
    await _expire_primary(session_maker, transports)
    await confirm_delivery(ui_client, payload)
    batch_id = payload["batch_id"]
    monkeypatch.setattr(followup_ops, "SessionLocal", session_maker)
    base = f"/ops/voucher-mailings/{batch_id}/followup"

    async def reports():
        response = await ui_client.get(base + "/status", headers={"X-Ops-Schedule-View": "1"})
        assert response.status_code == 200
        return response.json()["schedules"]

    first, expired, replacement = await reports()
    assert [row["slot"] for row in first["rows"]] == [1, 2]
    assert expired["rows"][0]["reason_code"] == scheduled_dispatch.PRIMARY_NOT_SENT
    await _record_legacy_stop(session_maker, batch_id, expired["id"])
    _, _, effective = await reports()
    assert effective["rows"][0]["reason_code"] == send_identity.TERMINALLY_STOPPED

    if second_api == "current":
        assert (await ui_client.post(f"{base}/schedules/{replacement['id']}/stop")).is_success
    else:
        await _record_legacy_stop(session_maker, batch_id, replacement["id"])
    result = (await ui_client.get(base + "/status", headers={"X-Ops-Schedule-View": "1"})).json()
    independent, _, repeated = result["schedules"]
    assert repeated["rows"] == effective["rows"]
    assert datetime.fromisoformat(repeated["stopped_at"]) > datetime.fromisoformat(effective["rows"][0]["checked_at"])
    section = (
        result["schedules_html"].split(f"Автоматический follow-up №{replacement['id']}</h2>")[1].split("</section>")[0]
    )
    assert effective["rows"][0]["checked_at"] in section
    assert "По этому получателю сохранена окончательная остановка" in section
    if second_api == "legacy":
        async with session_maker() as db:
            stored = await db.scalar(
                select(EasyWeekVoucherFollowupScheduleItem).where(
                    EasyWeekVoucherFollowupScheduleItem.schedule_id == replacement["id"]
                )
            )
            assert (stored.reason_code, stored.checked_at) == (
                "schedule_stopped",
                datetime.fromisoformat(repeated["stopped_at"]),
            )
    assert independent["rows"][0] == first["rows"][0]
    assert (await ui_client.post(f"{base}/schedules/{first['id']}/stop")).is_success
    independent, _, repeated = await reports()
    slot = independent["rows"][0]
    assert slot["reason_code"] == "schedule_stopped"
    assert datetime.fromisoformat(slot["checked_at"]) == datetime.fromisoformat(independent["stopped_at"])
    assert independent["rows"][1] == first["rows"][1]
    assert repeated["rows"] == effective["rows"]


async def test_legacy_stop_releases_interrupted_check_before_an_independent_window_closes(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    payload, _ = await _authorize_suffix_after_partial_delivery(session_maker, ui_client, transports, monkeypatch)
    monkeypatch.setattr(settings, "easyweek_location_map", location_map())
    # The last two approvals cover slot 2 only. Slot 1 has its own valid window.
    await _expire_primary(session_maker, transports)
    await confirm_delivery(ui_client, payload)
    assert (await ui_execute(session_maker)).status == "completed"
    batch_id = payload["batch_id"]

    async def reports():
        async with session_maker() as db:
            return await schedule_policy.schedule_reports(db, batch_id=batch_id)

    async with session_maker() as db:
        first, second = (
            await db.scalars(
                select(EasyWeekVoucherProductionBatchItem).order_by(EasyWeekVoucherProductionBatchItem.slot)
            )
        ).all()
    first_window_end = first.send_attempted_at + timedelta(days=4)
    clock = first_window_end - timedelta(minutes=6)
    sender = CountingSender()
    followup = StubTransports(reader=transports.reader_obj, sender=sender)

    async def tick():
        return await scheduled_dispatch.run_due_once(session_maker, transports=followup, now=lambda: clock)

    # The independent slot waits for a receipt. Its five-minute recheck falls
    # during the second slot's lease, one minute before its own window closes.
    assert await tick()
    await record_primary_status(session_maker, first, "delivered")
    await record_primary_status(session_maker, second, "delivered")
    clock += timedelta(minutes=4)
    entered = asyncio.Event()

    async def paused_history(*args, **kwargs):
        entered.set()
        await asyncio.Future()  # The worker is interrupted in this GET.

    with monkeypatch.context() as patch:
        patch.setattr(transports.reader_obj, "list_customer_bookings", paused_history)
        async with asyncio.timeout(15), asyncio.TaskGroup() as tasks:
            reader = tasks.create_task(tick())
            await entered.wait()
            clock += timedelta(minutes=1)
            assert not await tick()  # A genuinely active check still owns admission.
            assert sender.count == 0
            reader.cancel()
        assert reader.cancelled()

    independent, expired, interrupted = await reports()
    assert independent["rows"][0]["status"] == "waiting"
    assert interrupted["rows"][0]["status"] == "checking"
    await _record_legacy_stop(session_maker, batch_id, expired["id"], at=clock)
    _, _, stopped = await reports()
    assert stopped["rows"][0]["status"] == "stopped"
    assert stopped["rows"][0]["attempts"] == 0
    history = FakeHistoryReader(bookings={})
    monkeypatch.setattr(transports.reader_obj, "list_customer_bookings", history.list_customer_bookings)
    # The stopped reader's provider pause still applies to other positions.
    # Both the pause and the independent window end before the crashed lease expires.
    pause_until = clock + timedelta(seconds=20)
    async with session_maker.begin() as db:
        await schedule_cooldown.extend(db, interrupted["id"], pause_until)
    for _ in range(2):
        await tick()
    assert history.history_calls == [] and sender.count == 0
    async with session_maker() as db:
        slot = await db.scalar(
            select(EasyWeekVoucherFollowupScheduleItem).where(
                EasyWeekVoucherFollowupScheduleItem.schedule_id == interrupted["id"]
            )
        )
        assert (slot.status, slot.reason_code, slot.checked_at) == ("stopped", send_identity.TERMINALLY_STOPPED, clock)
        assert slot.lease_token is None and slot.next_check_at is None
    clock = pause_until
    assert await tick()
    assert history.history_calls == [(str(first.easyweek_customer_uuid), 1)]
    independent, _, after = await reports()
    assert (independent["rows"][0]["status"], sender.count) == ("attempted", 1)
    assert after["rows"] == stopped["rows"]
    assert await schedule_policy.stop_schedule(
        session_maker, batch_id=batch_id, schedule_id=independent["id"], principal="ops"
    )
    after_own_stop, _, _ = await reports()
    assert after_own_stop["rows"][0] == independent["rows"][0]


@pytest.mark.parametrize("completed_offset", [-1, 1])
async def test_ops_orders_historical_completed_check_against_first_stop(
    session_maker,
    production_configuration,
    binding_key,
    executor_enabled,
    ui_client,
    transports,
    monkeypatch,
    completed_offset,
):
    payload = await prepare_delivery(session_maker, transports, monkeypatch, count=1)
    payload["schedule"] = {"audience_mode": "delivered_unread", "start_days": 2, "end_days": 5}
    await confirm_delivery(ui_client, payload)
    await _expire_primary(session_maker, transports)
    await confirm_delivery(ui_client, payload)
    batch_id = payload["batch_id"]
    async with session_maker() as db:
        first, current = await schedule_policy.schedule_reports(db, batch_id=batch_id)

    moment = utcnow()
    await _record_legacy_stop(session_maker, batch_id, first["id"], at=moment)
    checked_at = moment + timedelta(seconds=completed_offset)
    async with session_maker.begin() as db:
        # Older workers finished a check on their own approval, even when the
        # operator had stopped the same source slot through the older approval.
        await db.execute(
            update(EasyWeekVoucherFollowupScheduleItem)
            .where(EasyWeekVoucherFollowupScheduleItem.schedule_id == current["id"])
            .values(
                status="excluded",
                reason_code="followup_future_booking_active",
                checked_at=checked_at,
                next_check_at=None,
                lease_token=None,
            )
        )

    monkeypatch.setattr(followup_ops, "SessionLocal", session_maker)
    base = f"/ops/voucher-mailings/{batch_id}/followup"
    response = await ui_client.get(base + "/status", headers={"X-Ops-Schedule-View": "1"})
    assert response.is_success
    report = response.json()
    schedule = report["schedules"][1]
    row = schedule["rows"][0]
    status = "stopped" if completed_offset > 0 else "excluded"
    reason = send_identity.TERMINALLY_STOPPED if completed_offset > 0 else "followup_future_booking_active"
    assert (row["status"], row["reason_code"], row["attempts"]) == (status, reason, 0)
    assert schedule["counters"] == {status: 1} and schedule["attempts"] == 0
    assert datetime.fromisoformat(row["checked_at"]) == min(checked_at, moment)
    section = (
        report["schedules_html"].split(f"Автоматический follow-up №{current['id']}</h2>")[1].split("</section>")[0]
    )
    assert row["checked_at"] in section
    assert ("По этому получателю сохранена окончательная остановка" in section) == (completed_offset > 0)
    async with session_maker() as db:
        runbook = Path(__file__).resolve().parents[3] / "docs/easyweek/VOUCHER_PRODUCTION_MAILING_RUNBOOK.md"
        sql = next(block for block in runbook.read_text().split("```sql") if "WITH positions AS (" in block)
        summary_sql = "WITH positions AS (" + sql.split("WITH positions AS (", 1)[1].split(";", 1)[0]
        counts = (await db.execute(text(summary_sql))).mappings()
        diagnostic = next(entry for entry in counts if entry["id"] == current["id"])
        assert (diagnostic["status"], diagnostic["positions"], diagnostic["spent_attempts"]) == (status, 1, 0)
        assert diagnostic["position_stopped_at"] == (moment if completed_offset > 0 else None)
        assert diagnostic["stop_reason"] == (reason if completed_offset > 0 else None)
        stored = await db.scalar(
            select(EasyWeekVoucherFollowupScheduleItem).where(
                EasyWeekVoucherFollowupScheduleItem.schedule_id == current["id"]
            )
        )
        assert (stored.status, stored.reason_code, stored.checked_at) == (
            "excluded",
            "followup_future_booking_active",
            checked_at,
        )
