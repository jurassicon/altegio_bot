"""Scheduled eligibility when WhatsApp has accepted a status ahead of its inbox worker."""

import asyncio
from datetime import timedelta

import pytest
from sqlalchemy import select

from altegio_bot.campaigns.easyweek_voucher_followup import callbacks, pending_statuses, scheduled_dispatch
from altegio_bot.models.models import EasyWeekVoucherFollowupCallback as Callback
from altegio_bot.models.models import WhatsAppEvent
from altegio_bot.settings import settings
from altegio_bot.tests.easyweek_voucher_followup_fixtures import NOW, PHONE_NUMBER_ID, person
from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import accepted
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize, authorize_next_voucher, reports
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_whatsapp_consent_ledger import CaptureProvider, _ingest, _process
from altegio_bot.tests.test_whatsapp_status_webhooks import _status_payload
from altegio_bot.webhooks import whatsapp


def payload(message_id, kind, *, phone=PHONE_NUMBER_ID, recipient=None):
    result = _status_payload(phone, message_id, kind)
    status = result["entry"][0]["changes"][0]["value"]["statuses"][0]
    status["recipient_id"] = recipient or person(1)["phone"][1:]
    status["timestamp"] = str(int((NOW - timedelta(days=1)).timestamp()))
    if kind == "failed":
        status["errors"] = [{"code": 131026, "title": "Recipient unavailable"}]
    return result


@pytest.mark.parametrize("signatures", [(False, True, True), (True, False, True), (False,)])
async def test_a_signed_repeat_proves_a_permanent_failure_for_the_next_voucher(session_maker, monkeypatch, signatures):
    _, carrier, sender = await authorize(session_maker)
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert sender.count == 1
    monkeypatch.setattr(settings, "whatsapp_allowed_phone_number_ids", PHONE_NUMBER_ID)
    first_signed = None
    events = []
    for index, signed in enumerate(signatures):
        message = payload("wamid.followup.1", "failed")
        # Distinct webhook envelopes carrying exactly the same delivery fact.
        message["entry"][0]["changes"][0]["value"]["statuses"][0]["errors"][0]["title"] = f"Notice {index}"
        response = await _ingest(session_maker, message, signed=signed, monkeypatch=monkeypatch)
        assert response.status_code == 200 and not response.json()["ignored"]
        event_id = response.json()["id"]
        events.append(event_id)
        await _process(session_maker, CaptureProvider(), event_id)
        if signed and first_signed is None:
            first_signed = event_id

    _, next_carrier, next_sender = await authorize_next_voucher(session_maker)
    next_sender.answers = [accepted("wamid.second-voucher")]
    assert await scheduled_dispatch.run_due_once(session_maker, transports=next_carrier, now=lambda: NOW)
    positions, sends = await reports(session_maker)
    if first_signed is not None:
        assert next_sender.count == 0
        assert positions[-1] == ("excluded", "followup_serious_delivery_failure")
        assert sends == [("failed", 1)]
    else:
        assert next_sender.count == 1 and sends == [("accepted", 1), ("accepted", 1)]
    async with session_maker() as db:
        fact = (await db.scalars(select(Callback))).one()
        assert fact.meta_error_code == 131026
        if first_signed is not None:
            assert fact.whatsapp_event_id == first_signed
            assert fact.authenticity == "signature_verified" and fact.match_state == "confirmed" and fact.route_proven
            if not signatures[0]:
                assert fact.evidence["previous_unverified_event_id"] == events[0]
        else:
            assert fact.authenticity == "unverified" and not fact.route_proven


@pytest.mark.parametrize("early", [True, False], ids=["unmatched-inbox", "late-journal"])
async def test_oversized_failure_code_preserves_the_following_signed_read(session_maker, monkeypatch, early):
    _, carrier, sender = await authorize(session_maker)
    clock = [NOW]
    monkeypatch.setattr(callbacks, "utcnow", lambda: clock[0])
    monkeypatch.setattr(settings, "whatsapp_allowed_phone_number_ids", PHONE_NUMBER_ID)
    simulated_post = sender.send_voucher_template

    async def respond_after_webhook(**kwargs):
        answer = await simulated_post(**kwargs)
        if not early:
            clock[0] += timedelta(hours=1)
        message = payload(answer.provider_message_id, "failed")
        statuses = message["entry"][0]["changes"][0]["value"]["statuses"]
        statuses[0]["errors"][0]["code"] = 2**40
        statuses.append({**statuses[0], "status": "read", "errors": []})
        response = await _ingest(session_maker, message, monkeypatch=monkeypatch)
        assert response.status_code == 200 and not response.json()["ignored"]
        event_id = response.json()["id"]
        async with session_maker.begin() as db:
            (await db.get(WhatsAppEvent, event_id)).received_at = clock[0]
        if early:
            await _process(session_maker, CaptureProvider(), event_id)
        return answer

    monkeypatch.setattr(sender, "send_voucher_template", respond_after_webhook)
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: clock[0])
    assert sender.count == 1 and await reports(session_maker) == ([("attempted", None)], [("read", 1)])
    async with session_maker() as db:
        facts = (await db.scalars(select(Callback).order_by(Callback.id))).all()
        assert [(f.kind, f.match_state, f.meta_error_code) for f in facts] == [
            ("failed", "conflicting", None),
            ("read", "confirmed", None),
        ]
        # Both events name the same second. The success stands and the
        # oversized error code supplies neither a class nor an ordering.
        assert facts[0].reason_code == callbacks.CONFLICT_ORDER_UNKNOWN


@pytest.mark.parametrize(
    ("mode", "kind", "expected_posts"),
    [
        ("delivered_unread", "read", 0),
        ("delivered_unread_or_read", "read", 1),
        ("delivered_unread_or_read", "failed", 0),
    ],
)
async def test_real_status_ingress_holds_then_ordinary_worker_decides(
    session_maker, monkeypatch, mode, kind, expected_posts
):
    batch, carrier, sender = await authorize(session_maker, mode=mode)
    monkeypatch.setattr(settings, "whatsapp_allowed_phone_number_ids", PHONE_NUMBER_ID)
    response = await _ingest(session_maker, payload(f"wamid.b{batch}s1", kind), monkeypatch=monkeypatch)
    assert response.status_code == 200 and not response.json()["ignored"]
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert await reports(session_maker) == ([("waiting", pending_statuses.PENDING_STATUS)], [])
    assert sender.count == 0
    await _process(session_maker, CaptureProvider(), response.json()["id"])
    async with session_maker() as db:
        assert (await db.get(WhatsAppEvent, response.json()["id"])).status == "processed"
    assert await scheduled_dispatch.run_due_once(
        session_maker, transports=carrier, now=lambda: NOW + timedelta(minutes=6)
    )
    assert sender.count == expected_posts
    states, sends = await reports(session_maker)
    if kind == "failed":
        # A signed delivered fact already exists on this exact message.
        assert states == [("waiting", "followup_delivery_failure_uncertain")]
    else:
        assert states[0][0] == ("attempted" if expected_posts else "excluded")
    assert len(sends) == expected_posts


async def test_foreign_status_does_not_hold_and_predeployment_queued_status_does(session_maker, monkeypatch):
    batch, carrier, sender = await authorize(session_maker, slots=[{"state": "delivered"}, {"state": "delivered"}])
    foreign = "0000000000222"
    monkeypatch.setattr(settings, "whatsapp_allowed_phone_number_ids", f"{PHONE_NUMBER_ID},{foreign}")
    for kwargs in ({"phone": foreign}, {"recipient": person(99)["phone"]}):
        data = payload(f"wamid.b{batch}s1", "failed", **kwargs)
        response = await _ingest(session_maker, data, monkeypatch=monkeypatch)
        assert response.status_code == 200 and not response.json()["ignored"]
    # An older ingress accepted this callback but had no new scheduling code.
    async with session_maker.begin() as db:
        db.add(
            WhatsAppEvent(
                dedupe_key="old-api",
                status="failed",
                inbound_authenticity="signature_verified",
                payload=payload(f"wamid.b{batch}s2", "read", recipient=person(2)["phone"]),
            )
        )
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    states, sends = await reports(session_maker)
    assert states == [("attempted", None), ("waiting", pending_statuses.PENDING_STATUS)]
    assert sender.count == len(sends) == 1


async def test_signed_ingress_winning_final_claim_lock_prevents_post(session_maker, monkeypatch):
    batch, carrier, sender = await authorize(session_maker)
    monkeypatch.setattr(settings, "whatsapp_allowed_phone_number_ids", PHONE_NUMBER_ID)
    ingress_holds_lock, allow_commit, claiming = asyncio.Event(), asyncio.Event(), asyncio.Event()
    fence = whatsapp.fence_ingress
    original_check = pending_statuses.pending_status_reason

    async def hold_ingress(session, data):
        await fence(session, data)
        ingress_holds_lock.set()
        await allow_commit.wait()

    async def notify_final_check(session, **kwargs):
        if kwargs["locking"]:
            claiming.set()
        return await original_check(session, **kwargs)

    monkeypatch.setattr(whatsapp, "fence_ingress", hold_ingress)
    monkeypatch.setattr(pending_statuses, "pending_status_reason", notify_final_check)
    async with asyncio.timeout(15), asyncio.TaskGroup() as tasks:
        ingestion = tasks.create_task(
            _ingest(session_maker, payload(f"wamid.b{batch}s1", "read"), monkeypatch=monkeypatch)
        )
        await ingress_holds_lock.wait()
        worker = tasks.create_task(scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW))
        await claiming.wait()
        allow_commit.set()
    assert ingestion.result().status_code == 200 and worker.result()
    assert await reports(session_maker) == ([("waiting", pending_statuses.PENDING_STATUS)], [])
    assert sender.count == 0


async def test_unprocessed_failure_of_an_earlier_primary_attempt_of_the_same_customer(session_maker, monkeypatch):
    from altegio_bot.tests.easyweek_voucher_followup_fixtures import PERIOD_END, PERIOD_START, seed_source_batch

    _, carrier, sender = await authorize(session_maker)
    previous, _ = await seed_source_batch(
        session_maker,
        slots=[{"state": "accepted", "reuse_card": True, "booking_uuid": person(25)["booking_uuid"]}],
        period_start=PERIOD_START - timedelta(days=31),
        period_end=PERIOD_END - timedelta(days=31),
    )
    monkeypatch.setattr(settings, "whatsapp_allowed_phone_number_ids", PHONE_NUMBER_ID)
    response = await _ingest(session_maker, payload(f"wamid.b{previous}s1", "failed"), monkeypatch=monkeypatch)
    assert response.status_code == 200 and not response.json()["ignored"]
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert await reports(session_maker) == ([("waiting", pending_statuses.PENDING_STATUS)], [])
    await _process(session_maker, CaptureProvider(), response.json()["id"])
    assert await scheduled_dispatch.run_due_once(
        session_maker, transports=carrier, now=lambda: NOW + timedelta(minutes=6)
    )
    assert await reports(session_maker) == ([("excluded", "followup_serious_delivery_failure")], [])
    assert sender.count == 0


async def test_failed_mixed_webhook_holds_after_the_exact_signed_read_was_saved(session_maker, monkeypatch):
    from sqlalchemy import select

    from altegio_bot.models.models import EasyWeekVoucherProductionDeliveryReceipt as Receipt
    from altegio_bot.workers import whatsapp_inbox_worker

    batch, carrier, sender = await authorize(session_maker, mode="delivered_unread_or_read")
    monkeypatch.setattr(settings, "whatsapp_allowed_phone_number_ids", PHONE_NUMBER_ID)
    data = payload(f"wamid.b{batch}s1", "read")
    data["entry"][0]["changes"][0]["value"]["messages"] = [
        {
            "id": "synthetic.unrelated",
            "from": person(9)["phone"][1:],
            "type": "text",
            "text": {"body": "Hallo!"},
            "timestamp": str(int(NOW.timestamp())),
        }
    ]
    response = await _ingest(session_maker, data, monkeypatch=monkeypatch)
    assert response.status_code == 200
    event_id = response.json()["id"]

    async def fail_after_status(*args, **kwargs):
        assert kwargs["statuses_handled"]
        raise RuntimeError("synthetic failure processing the other recipient")

    monkeypatch.setattr(whatsapp_inbox_worker, "handle_event", fail_after_status)
    await _process(session_maker, CaptureProvider(), event_id)
    async with session_maker() as session:
        assert (await session.get(WhatsAppEvent, event_id)).status == "failed"
        receipt = (await session.scalars(select(Receipt).where(Receipt.whatsapp_event_id == event_id))).one()
        assert receipt.kind == "read" and receipt.authenticity == "signature_verified" and receipt.route_proven
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert await reports(session_maker) == ([("waiting", pending_statuses.PENDING_STATUS)], [])
    assert sender.count == 0


async def test_old_pending_events_are_searched_by_id_before_unpacking_their_statuses(session_maker):
    import json

    from sqlalchemy import text

    # The last event was accepted by an older ingress. Its ID and kind have
    # whitespace accepted by str.strip(). Neither a row cap nor exact raw JSON
    # containment may hide it.
    sample = payload("\u00a0fixture-message-ID\u202f", "\tRead\u3000")
    async with session_maker.begin() as db:
        await db.execute(
            text("""
                INSERT INTO whatsapp_events (dedupe_key, status, query, headers, payload)
                SELECT 'bulk-' || n, 'failed', '{}', '{}',
                       CAST(replace(:sample, 'fixture-message-ID', 'message-' || n) AS jsonb)
                  FROM generate_series(1, 20000) n
            """),
            {"sample": json.dumps(sample)},
        )
        await db.execute(text("ANALYZE whatsapp_events"))
        for message_id, matches in (("message-20000", 1), ("message-20001", 0)):
            params = {
                "source_id": message_id,
                "related": [message_id],
                "followups": [],
                "primary_ids": [message_id],
                "sender_digest": "unused",
                "recipient_digest": "unused",
                "limit": 257,
                "ws": "\u00a0 \t\u202f\u3000",
            }
            plan = await db.scalar(
                text("EXPLAIN (ANALYZE, VERBOSE, FORMAT JSON) " + pending_statuses._QUEUED.text), params
            )
            root = plan[0]["Plan"]
            assert root["Actual Rows"] == matches
            pending = [root]
            index_names = []
            while pending:
                node = pending.pop()
                if node.get("Function Name") == "jsonb_path_query":
                    assert node["Actual Loops"] <= matches
                if "Index Name" in node:
                    index_names.append(node["Index Name"])
                pending.extend(node.get("Plans", ()))
            assert "ix_wa_pending_status_message_keys" in index_names
