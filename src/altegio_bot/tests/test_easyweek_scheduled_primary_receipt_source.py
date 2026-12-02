"""A primary status counter is historical; a signed receipt on its frozen route is proof."""

from datetime import timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert

from altegio_bot.campaigns.easyweek_voucher_followup import scheduled_dispatch
from altegio_bot.campaigns.easyweek_voucher_production import delivery_evidence, ledger
from altegio_bot.models.models import EasyWeekVoucherProductionBatchItem as Item
from altegio_bot.models.models import EasyWeekVoucherProductionDeliveryFailure as Failure
from altegio_bot.models.models import WhatsAppEvent
from altegio_bot.ops import voucher_followup as ops
from altegio_bot.settings import settings
from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
    NOW,
    PERIOD_END,
    PERIOD_START,
    PHONE_NUMBER_ID,
    person,
    seed_source_batch,
)
from altegio_bot.tests.test_easyweek_scheduled_evidence_order import enqueue
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize, reports
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_whatsapp_consent_ledger import CaptureProvider, _process


async def prior_primary(session_maker, monkeypatch, code):
    monkeypatch.setattr(settings, "whatsapp_allowed_phone_number_ids", PHONE_NUMBER_ID)
    previous, _ = await seed_source_batch(
        session_maker,
        slots=[{"state": "accepted", "reuse_card": True, "booking_uuid": person(25)["booking_uuid"]}],
        period_start=PERIOD_START - timedelta(days=31),
        period_end=PERIOD_END - timedelta(days=31),
    )
    message_id = f"wamid.b{previous}s1"
    unsigned = await enqueue(session_maker, monkeypatch, message_id, "failed", signed=False, error_code=code)
    await _process(session_maker, CaptureProvider(), unsigned)

    async def keep_first(db, values, *, table=Failure):
        return await db.scalar(
            insert(table).values(**values).on_conflict_do_nothing(index_elements=["fact_key"]).returning(table.id)
        )

    with monkeypatch.context() as patch:
        patch.setattr(delivery_evidence, "_insert_fact", keep_first)
        signed = await enqueue(session_maker, patch, message_id, "failed", error_code=code, title="repeat")
        await _process(session_maker, CaptureProvider(), signed)
    async with session_maker() as db:
        fact = await db.scalar(select(Failure).where(Failure.provider_message_id == message_id))
        assert fact.authenticity == "unverified" and fact.route_proven
    return message_id


@pytest.mark.parametrize("code", [131000, 131026])
@pytest.mark.parametrize("processed", [False, True], ids=["queued", "processed"])
@pytest.mark.parametrize(
    "kind,origin", [("delivered", "foreign"), ("delivered", "unsigned"), ("read", "unsigned"), ("read", "verified")]
)
async def test_recovered_primary_failure_obeys_the_signed_positive_route(
    session_maker, monkeypatch, ui_client, code, processed, kind, origin
):
    batch, carrier, sender = await authorize(session_maker)
    message_id = await prior_primary(session_maker, monkeypatch, code)
    event = await enqueue(
        session_maker,
        monkeypatch,
        message_id,
        kind,
        signed=origin != "unsigned",
        recipient=person(2)["phone"] if origin == "foreign" else None,
    )
    if processed:
        await _process(session_maker, CaptureProvider(), event)
        async with session_maker() as db:
            (delivered_at, read_at) = (
                await db.execute(select(Item.delivered_at, Item.read_at).where(Item.provider_message_id == message_id))
            ).one()
            assert delivered_at is not None and (read_at is not None) == (kind == "read")

    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    if origin == "verified":
        status, reason = (
            "waiting",
            ("followup_delivery_failure_uncertain" if processed else "followup_source_status_pending"),
        )
    elif code == 131026:
        status, reason = "excluded", "followup_serious_delivery_failure"
    else:
        status, reason = "attempted", None
    assert (await reports(session_maker))[0] == [(status, reason)]
    assert sender.count == int(status == "attempted")
    monkeypatch.setattr(ops, "SessionLocal", session_maker)
    response = await ui_client.get(
        f"/ops/voucher-mailings/{batch}/followup/status", headers={"X-Ops-Schedule-View": "1"}
    )
    assert response.is_success
    report = response.json()
    (row,) = report["schedules"][0]["rows"]
    assert (row["status"], row["reason_code"], row["attempts"]) == (status, reason, sender.count)
    label = {"waiting": "Ожидает", "excluded": "Исключено", "attempted": "Попытка израсходована"}[status]
    detail = {
        "followup_source_status_pending": (
            "Для допуска требуется обработать весь webhook WhatsApp. Статус сообщения мог уже сохраниться, "
            "пока другие сообщения из этого события ожидают обработки или их обработка завершилась ошибкой."
        ),
        "followup_delivery_failure_uncertain": "Сведения об ошибке на этом маршруте не позволяют подтвердить допуск.",
        "followup_serious_delivery_failure": "На этом маршруте подтверждён постоянный отказ Meta для адресата.",
        None: "",
    }[reason]
    assert (
        f"<td>{label}</td><td>{detail}</td><td>{row['checked_at']}</td><td>{sender.count}</td>"
        in report["schedules_html"]
    )


@pytest.mark.parametrize("case", ["legacy-mark-without-event", "later-proven-receipt", "source-event-expired"])
async def test_known_irrelevant_primary_callback_does_not_clear_other_evidence(session_maker, monkeypatch, case):
    _, carrier, sender = await authorize(session_maker)
    message_id = await prior_primary(session_maker, monkeypatch, 131000)
    if case == "legacy-mark-without-event":
        assert (
            await ledger.record_webhook_transition(session_maker, provider_message_id=message_id, status="delivered")
        ).applied
    foreign = await enqueue(session_maker, monkeypatch, message_id, "read", recipient=person(2)["phone"])
    await _process(session_maker, CaptureProvider(), foreign)
    if case == "source-event-expired":
        async with session_maker.begin() as db:
            await db.delete(await db.get(WhatsAppEvent, foreign))
    if case == "later-proven-receipt":
        signed = await enqueue(session_maker, monkeypatch, message_id, "delivered")
        await _process(session_maker, CaptureProvider(), signed)
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert (await reports(session_maker))[0] == [("waiting", "followup_delivery_failure_uncertain")]
    assert sender.count == 0
