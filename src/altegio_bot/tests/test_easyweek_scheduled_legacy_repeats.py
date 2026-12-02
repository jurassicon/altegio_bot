"""Read-only scheduled admission over callback rows written by the older inbox."""

from datetime import timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert

from altegio_bot.campaigns.easyweek_voucher_followup import callbacks, scheduled_dispatch
from altegio_bot.campaigns.easyweek_voucher_production import delivery_evidence
from altegio_bot.models.models import EasyWeekVoucherFollowupCallback as Callback
from altegio_bot.models.models import EasyWeekVoucherProductionDeliveryFailure as Failure
from altegio_bot.models.models import WhatsAppEvent
from altegio_bot.ops import voucher_followup as followup_ops
from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
    NOW,
    PERIOD_END,
    PERIOD_START,
    person,
    seed_source_batch,
)
from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import CountingSender, accepted
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize, authorize_next_voucher, reports
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_easyweek_scheduled_status_backlog import payload
from altegio_bot.tests.test_easyweek_voucher_followup_send import _ready, _run
from altegio_bot.tests.test_whatsapp_consent_ledger import CaptureProvider, _ingest, _process
from altegio_bot.webhooks.whatsapp_statuses import extract_statuses
from altegio_bot.workers import whatsapp_inbox_worker

MESSAGE = "wamid.before.upgrade"
UNCERTAIN = ("waiting", "followup_delivery_failure_uncertain")
PERMANENT = ("excluded", "followup_serious_delivery_failure")
SENT = ("attempted", None)


async def _previous_followup(db, manual):
    sender = CountingSender(answers=[accepted(MESSAGE)])
    if manual:
        batch, reader = await _ready(db, slots=[{"state": "delivered"}])
        await _run(db, batch_id=batch, sender=sender, reader=reader)
    else:
        _, carrier, sender = await authorize(db)
        sender.answers = [accepted(MESSAGE)]
        assert await scheduled_dispatch.run_due_once(db, transports=carrier, now=lambda: NOW)
    assert sender.count == 1


async def _enqueue(db, patch, message_id, kind, *, signed=True, code=131026, at=NOW, recipient=None, version=1):
    envelope = payload(message_id, kind, recipient=recipient)
    status = envelope["entry"][0]["changes"][0]["value"]["statuses"][0]
    status["timestamp"] = str(int(at.timestamp())) if at else "unknown"
    status["pricing"] = {"envelope_version": version}
    if kind == "failed":
        status["errors"][0]["code"] = code
    reply = await _ingest(db, envelope, signed=signed, monkeypatch=patch)
    assert reply.status_code == 200 and not reply.json()["ignored"]
    return reply.json()["id"]


def _pre_upgrade_inbox(patch):
    # Older workers advanced the send on a signed repeat, but ON CONFLICT kept
    # the first callback unchanged. They also did not reclassify earlier failures.
    current_insert = callbacks._insert_fact

    async def preserve_first(db, values):
        fact_id = await current_insert(db, values)
        if fact_id is None:
            return await db.scalar(select(Callback.id).where(Callback.fact_key == values["fact_key"]))
        return fact_id

    async def advance(db, row, **kwargs):
        return callbacks._advance(row, **kwargs)

    patch.setattr(callbacks, "_insert_fact", preserve_first)
    patch.setattr(callbacks, "_apply_signed_status", advance)


async def _next(db, expected, ui_client, monkeypatch):
    batch, second, sender = await authorize_next_voucher(db)
    assert await scheduled_dispatch.run_due_once(db, transports=second, now=lambda: NOW)
    assert sender.count == int(expected == SENT)
    states, _ = await reports(db)
    assert states[-1] == expected
    monkeypatch.setattr(followup_ops, "SessionLocal", db)
    response = await ui_client.get(
        f"/ops/voucher-mailings/{batch}/followup/status", headers={"X-Ops-Schedule-View": "1"}
    )
    assert response.is_success
    report = response.json()
    (schedule,) = report["schedules"]
    (row,) = schedule["rows"]
    assert (row["status"], row["reason_code"], row["attempts"]) == (*expected, sender.count)
    assert schedule["counters"] == {expected[0]: 1} and schedule["attempts"] == sender.count
    label, reason = {
        PERMANENT: ("Исключено", "На этом маршруте подтверждён постоянный отказ Meta для адресата."),
        UNCERTAIN: ("Ожидает", "Сведения об ошибке на этом маршруте не позволяют подтвердить допуск."),
        SENT: ("Попытка израсходована", ""),
    }[expected]
    assert (
        f"<td>{label}</td><td>{reason}</td><td>{row['checked_at']}</td><td>{sender.count}</td>"
        in report["schedules_html"]
    )


@pytest.mark.parametrize(
    ("manual", "repeat", "expected"),
    [
        (True, "signed", PERMANENT),
        (False, "signed", PERMANENT),
        (True, "unsigned", SENT),
        (True, "foreign", SENT),
        (True, "another_id", SENT),
        (True, "other_code", UNCERTAIN),
        (True, "missing_time", UNCERTAIN),
    ],
)
async def test_retained_failure_of_previous_followup(session_maker, monkeypatch, ui_client, manual, repeat, expected):
    await _previous_followup(session_maker, manual)
    with monkeypatch.context() as patch:
        _pre_upgrade_inbox(patch)
        original = await _enqueue(
            session_maker, patch, MESSAGE, "failed", signed=False, at=None if repeat == "missing_time" else NOW
        )
        await _process(session_maker, CaptureProvider(), original)
        repeated = await _enqueue(
            session_maker,
            patch,
            "wamid.someone.else" if repeat == "another_id" else MESSAGE,
            "failed",
            signed=repeat != "unsigned",
            recipient=person(2)["phone"] if repeat == "foreign" else None,
            code=1234567 if repeat == "other_code" else 131026,
            at=None if repeat == "missing_time" else NOW,
            version=2,
        )
        await _process(session_maker, CaptureProvider(), repeated)
    await _next(session_maker, expected, ui_client, monkeypatch)
    async with session_maker() as db:
        fact = await db.scalar(select(Callback).where(Callback.whatsapp_event_id == original))
        assert fact.authenticity == "unverified" and not fact.route_proven
        assert (await db.get(WhatsAppEvent, repeated)).status == "processed"


@pytest.mark.parametrize(
    ("manual", "kind", "seconds", "expected"),
    [
        (True, "read", -1, UNCERTAIN),
        (False, "delivered", -1, UNCERTAIN),
        (True, "read", 0, UNCERTAIN),
        (True, "delivered", 1, SENT),
        (True, "read", None, UNCERTAIN),
    ],
)
async def test_retained_positive_orders_historical_transient_failure(
    session_maker, monkeypatch, ui_client, manual, kind, seconds, expected
):
    await _previous_followup(session_maker, manual)
    with monkeypatch.context() as patch:
        _pre_upgrade_inbox(patch)
        failed = await _enqueue(session_maker, patch, MESSAGE, "failed", code=131000)
        await _process(session_maker, CaptureProvider(), failed)
        instant = NOW + timedelta(seconds=seconds) if seconds is not None else None
        for signed in (False, True):
            event = await _enqueue(session_maker, patch, MESSAGE, kind, signed=signed, at=instant, version=int(signed))
            await _process(session_maker, CaptureProvider(), event)
    await _next(session_maker, expected, ui_client, monkeypatch)
    async with session_maker() as db:
        rows = (await db.scalars(select(Callback).where(Callback.provider_message_id == MESSAGE))).all()
        assert {(f.kind, f.authenticity) for f in rows} == {("failed", "signature_verified"), (kind, "unverified")}


@pytest.mark.parametrize("foreign", [False, True])
async def test_old_primary_processing_clock_and_ingress_clock_disagree(session_maker, monkeypatch, foreign):
    _, carrier, sender = await authorize(session_maker)
    first, _ = await seed_source_batch(
        session_maker,
        slots=[{"state": "accepted", "reuse_card": True, "booking_uuid": person(25)["booking_uuid"]}],
        period_start=PERIOD_START - timedelta(days=31),
        period_end=PERIOD_END - timedelta(days=31),
    )

    async def old_insert(db, values, *, table=Failure):
        return await db.scalar(
            insert(table).values(**values).on_conflict_do_nothing(index_elements=["fact_key"]).returning(table.id)
        )

    with monkeypatch.context() as patch:
        patch.setattr(delivery_evidence, "_insert_fact", old_insert)
        # The old worker validated the timestamp against the processing clock.
        patch.setattr(
            whatsapp_inbox_worker, "_extract_statuses", lambda body, event: extract_statuses(body, observed_at=NOW)
        )
        for signed in (False, True):
            event = await _enqueue(
                session_maker,
                patch,
                f"wamid.b{first}s1",
                "failed",
                signed=signed,
                version=int(signed),
                recipient=person(2)["phone"] if signed and foreign else None,
            )
            async with session_maker.begin() as db:
                (await db.get(WhatsAppEvent, event)).received_at = NOW - timedelta(minutes=7)
            await _process(session_maker, CaptureProvider(), event)
    async with session_maker() as db:
        journal = await db.get(WhatsAppEvent, event)
        assert journal.inbound_authenticity == "signature_verified" and journal.status == "processed"
        assert extract_statuses(journal.payload, observed_at=journal.received_at)[0]["event_at"] is None
        old = await db.scalar(select(Failure).where(Failure.authenticity == "unverified"))
        assert old.event_at == NOW
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert sender.count == int(foreign)
    positions, _ = await reports(session_maker)
    assert positions == [SENT if foreign else UNCERTAIN]


@pytest.mark.parametrize(("seconds", "expected"), [(-1, UNCERTAIN), (1, SENT)])
async def test_pending_read_of_manual_followup_waits_for_recovered_transient(
    session_maker, monkeypatch, seconds, expected
):
    await _previous_followup(session_maker, True)
    with monkeypatch.context() as patch:
        _pre_upgrade_inbox(patch)
        for signed in (False, True):
            event = await _enqueue(
                session_maker, patch, MESSAGE, "failed", signed=signed, code=131000, version=int(signed)
            )
            await _process(session_maker, CaptureProvider(), event)
    _, carrier, sender = await authorize_next_voucher(session_maker)
    pending = await _enqueue(session_maker, monkeypatch, MESSAGE, "read", at=NOW + timedelta(seconds=seconds))
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert sender.count == 0
    positions, _ = await reports(session_maker)
    assert positions[-1] == ("waiting", "followup_source_status_pending")
    await _process(session_maker, CaptureProvider(), pending)
    assert await scheduled_dispatch.run_due_once(
        session_maker, transports=carrier, now=lambda: NOW + timedelta(minutes=6)
    )
    assert sender.count == int(expected == SENT)
    positions, _ = await reports(session_maker)
    assert positions[-1] == expected


@pytest.mark.parametrize("extra_envelope", [False, True])
async def test_historical_followup_at_the_journal_limit(session_maker, monkeypatch, ui_client, extra_envelope):
    from altegio_bot.campaigns.easyweek_voucher_followup import historical_primary_failures

    await _previous_followup(session_maker, True)
    with monkeypatch.context() as patch:
        _pre_upgrade_inbox(patch)
        for signed in (False, True):
            event = await _enqueue(
                session_maker, patch, MESSAGE, "failed", signed=signed, code=131000, version=int(signed)
            )
            await _process(session_maker, CaptureProvider(), event)
    if extra_envelope:
        extra = await _enqueue(session_maker, monkeypatch, MESSAGE, "sent")
        await _process(session_maker, CaptureProvider(), extra)
    # Even if a matching failure occurs inside the first page, a bounded
    # read cannot claim to know every signed status beyond the cap.
    monkeypatch.setattr(historical_primary_failures, "MAX_HISTORICAL_FACTS", 1)
    await _next(session_maker, UNCERTAIN if extra_envelope else SENT, ui_client, monkeypatch)
