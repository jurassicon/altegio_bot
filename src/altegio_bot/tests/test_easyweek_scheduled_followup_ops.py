"""A schedule can be read and cancelled even before the primary posts its first voucher."""

from sqlalchemy import func, select

from altegio_bot.models.models import EasyWeekVoucherFollowupRun, EasyWeekVoucherFollowupSend
from altegio_bot.ops import voucher_followup as ops
from altegio_bot.tests.easyweek_voucher_10eur_fixtures import CONFIRM_URL, PLAN_URL
from altegio_bot.tests.easyweek_voucher_followup_fixtures import TemplateReader
from altegio_bot.tests.test_easyweek_voucher_schedule_authorisation import prepare_delivery


async def test_status_page_and_json_report_then_stop_before_first_run(
    session_maker, production_configuration, binding_key, executor_enabled, ui_client, transports, monkeypatch
):
    monkeypatch.setattr(ops, "SessionLocal", session_maker)
    proof = ops.preview_module.prove_meta_followup_template

    async def template_proof():
        return await proof(TemplateReader())

    monkeypatch.setattr(ops.preview_module, "prove_meta_followup_template", template_proof)
    payload = await prepare_delivery(session_maker, transports, monkeypatch, count=2)
    batch_id = payload["batch_id"]
    payload["schedule"] = {"audience_mode": "delivered_unread", "start_days": 7, "end_days": 12}
    offer = (await ui_client.post(PLAN_URL, json=payload)).json()["approval"]
    confirmed = await ui_client.post(
        CONFIRM_URL,
        json={
            "approval_id": offer["approval_id"],
            "confirmed_count": 2,
            "confirmed_amount_minor": 0,
            "confirmed_followup_digest": offer["scheduled_followup"]["confirmation_digest"],
        },
    )
    assert confirmed.status_code == 200, confirmed.text
    base = f"/ops/voucher-mailings/{batch_id}/followup"
    data = (await ui_client.get(base + "/status")).json()
    assert data["run"] is None
    (schedule,) = data["schedules"]
    assert schedule["counters"] == {"waiting": 2}
    assert schedule["attempts"] == 0
    assert schedule["authorized_count"] == 2
    assert all(row["checked_at"] is None for row in schedule["rows"])
    assert all(row["opens_at"] is None and row["closes_at"] is None for row in schedule["rows"])
    page = await ui_client.get(base)
    assert "Остановить расписание" in page.text
    stop = f"/schedules/{schedule['id']}/stop"
    assert (await ui_client.get(base + stop)).status_code == 405
    assert (await ui_client.post(base + stop, headers={"X-Ops-CSRF": "bad"})).status_code == 403
    assert (await ui_client.post(f"/ops/voucher-mailings/{batch_id + 1}/followup" + stop)).status_code == 404
    for _ in range(2):
        reply = await ui_client.post(base + stop)
        assert reply.status_code == 200, reply.text
    (stopped,) = (await ui_client.get(base + "/status")).json()["schedules"]
    assert stopped["stopped_at"]
    assert stopped["counters"] == {"stopped": 2}
    assert all(row["reason_code"] == "schedule_stopped" for row in stopped["rows"])
    assert all(row["checked_at"] for row in stopped["rows"])
    assert "Расписание остановлено" in (await ui_client.get(base)).text
    async with session_maker() as db:
        for table in (EasyWeekVoucherFollowupRun, EasyWeekVoucherFollowupSend):
            assert await db.scalar(select(func.count()).select_from(table)) == 0
