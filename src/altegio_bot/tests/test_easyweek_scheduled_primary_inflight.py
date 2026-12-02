"""A previous primary voucher can publish its message ID while another voucher is due."""

from datetime import timedelta

import pytest
from sqlalchemy import select

from altegio_bot.campaigns.easyweek_voucher_followup import pending_statuses, scheduled_dispatch
from altegio_bot.campaigns.easyweek_voucher_production import ledger
from altegio_bot.campaigns.easyweek_voucher_production.composition import source_proof_digest
from altegio_bot.models.models import (
    VOUCHER_PRODUCTION_ITEM_SEND_CLAIMED,
    VOUCHER_PRODUCTION_ITEM_SEND_UNKNOWN,
    CampaignRecipient,
)
from altegio_bot.models.models import EasyWeekVoucherProductionBatchItem as Item
from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
    NOW,
    PERIOD_END,
    PERIOD_START,
    PHONE_NUMBER_ID,
    person,
    seed_source_batch,
)
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize, reports
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_easyweek_scheduled_status_backlog import payload
from altegio_bot.tests.test_easyweek_voucher_delivery_failures import _accept, _identity_for
from altegio_bot.tests.test_whatsapp_consent_ledger import CaptureProvider, _ingest, _process


async def claim_earlier_voucher(session_maker, monkeypatch, *, customer=1, sender=PHONE_NUMBER_ID, destination=None):
    earlier_batch, recipients = await seed_source_batch(
        session_maker,
        slots=[
            {
                "index": customer,
                "status": "paid",
                "attempted": False,
                "reuse_card": customer == 1,
                "booking_uuid": person(25)["booking_uuid"],
            }
        ],
        period_start=PERIOD_START - timedelta(days=31),
        period_end=PERIOD_END - timedelta(days=31),
    )
    async with session_maker.begin() as db:
        item = (await db.scalars(select(Item).where(Item.batch_id == earlier_batch))).one()
        recipient = await db.get(CampaignRecipient, recipients[0])
        item.source_proof_digest = source_proof_digest(recipient)

    monkeypatch.setattr(ledger, "utcnow", lambda: NOW - timedelta(seconds=5))
    claim = await ledger.claim_send(
        session_maker,
        identity=await _identity_for(session_maker, earlier_batch),
        batch_id=earlier_batch,
        slot=1,
        plan_digest="d" * 64,
        live_guard_reproven_at=NOW - timedelta(seconds=5),
        template_code="new_client_voucher_10eur_v2",
        meta_template_name="kitilash_ka_new_client_voucher_10eur_v2",
        template_language="de",
        sender_id=None,
        sender_phone_number_id=sender,
        destination_phone=destination or person(customer)["phone"],
    )
    assert claim.granted, claim.reason
    return earlier_batch


@pytest.mark.parametrize("failed", [True, False])
async def test_earlier_primary_claim_holds_scheduled_voucher_until_its_outcome(session_maker, monkeypatch, failed):
    _, carrier, sender = await authorize(session_maker)
    earlier_batch = await claim_earlier_voucher(session_maker, monkeypatch)
    message_id = "wamid.earlier.primary"
    if failed:
        event = payload(message_id, "failed")
        event["entry"][0]["changes"][0]["value"]["statuses"][0]["timestamp"] = str(int(NOW.timestamp()))
        accepted = await _ingest(session_maker, event, signed=True, monkeypatch=monkeypatch)
        assert accepted.status_code == 200 and not accepted.json()["ignored"]

    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert sender.count == 0
    assert await reports(session_maker) == ([("waiting", pending_statuses.PENDING_STATUS)], [])

    assert (await _accept(session_maker, earlier_batch, message_id)).applied
    clock = NOW + timedelta(minutes=6)
    if failed:
        # The ID now exists, but the signed failure still awaits the inbox.
        assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: clock)
        assert sender.count == 0
        assert await reports(session_maker) == ([("waiting", pending_statuses.PENDING_STATUS)], [])
        await _process(session_maker, CaptureProvider(), accepted.json()["id"])
        clock += timedelta(minutes=6)
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: clock)
    assert sender.count == int(not failed)
    if failed:
        assert await reports(session_maker) == ([("excluded", "followup_serious_delivery_failure")], [])
    else:
        assert await reports(session_maker) == ([("attempted", None)], [("accepted", 1)])


@pytest.mark.parametrize(
    "case", ["different_customer", "different_sender", "different_destination", "terminal_unknown"]
)
async def test_unrelated_or_resolved_primary_does_not_hold_the_followup(session_maker, monkeypatch, case):
    _, carrier, sender = await authorize(session_maker)
    batch = await claim_earlier_voucher(
        session_maker,
        monkeypatch,
        customer=2 if case == "different_customer" else 1,
        sender="222222222222222" if case == "different_sender" else PHONE_NUMBER_ID,
        destination=person(2)["phone"] if case == "different_destination" else person(1)["phone"],
    )
    if case == "terminal_unknown":
        result = await ledger.record_item_outcome(
            session_maker,
            batch_id=batch,
            slot=1,
            status=VOUCHER_PRODUCTION_ITEM_SEND_UNKNOWN,
            expected_statuses=frozenset({VOUCHER_PRODUCTION_ITEM_SEND_CLAIMED}),
            reconciliation_required=True,
            attempt_outcome="unknown",
        )
        assert result.applied
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert sender.count == 1
    assert await reports(session_maker) == ([("attempted", None)], [("accepted", 1)])
