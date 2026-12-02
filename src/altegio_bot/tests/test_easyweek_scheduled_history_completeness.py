"""A retained send projection and its signed callbacks must tell a complete story."""

from datetime import timedelta

import pytest
from sqlalchemy import select

from altegio_bot.campaigns.easyweek_voucher_followup import callbacks, scheduled_dispatch
from altegio_bot.models.models import EasyWeekVoucherFollowupCallback as Callback
from altegio_bot.models.models import EasyWeekVoucherFollowupSend as Send
from altegio_bot.models.models import WhatsAppEvent
from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
    NOW,
    PERIOD_END,
    PERIOD_START,
    person,
    seed_source_batch,
)
from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import CountingSender, accepted
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_easyweek_scheduled_legacy_repeats import (
    MESSAGE,
    PERMANENT,
    SENT,
    UNCERTAIN,
    _enqueue,
    _next,
    _pre_upgrade_inbox,
    _previous_followup,
)
from altegio_bot.tests.test_easyweek_voucher_followup_send import _ready, _run
from altegio_bot.tests.test_whatsapp_consent_ledger import CaptureProvider, _process


async def _receipt(db, patch, kind, *, message=MESSAGE, **fields):
    event_id = await _enqueue(db, patch, message, kind, **fields)
    await _process(db, CaptureProvider(), event_id)
    return event_id


async def _forget_envelope(db, event_id):
    # The signed repeat referenced no projection in the old first-write-wins
    # inbox. Its envelope is absent in this historical snapshot.
    async with db.begin() as session:
        await session.delete(await session.get(WhatsAppEvent, event_id))


@pytest.mark.parametrize(
    ("manual", "history", "expected"),
    [
        (True, "bound", SENT),
        (False, "bound", SENT),
        (False, "without_binding_marker", UNCERTAIN),
        (False, "different_projection", UNCERTAIN),
        (False, "later_read", UNCERTAIN),
        (False, "permanent", PERMANENT),
    ],
)
async def test_early_failure_without_meta_time_is_identified_by_its_binding(
    session_maker, monkeypatch, ui_client, manual, history, expected
):
    # Meta can publish the callback before its POST returns the message ID.
    monkeypatch.setattr(callbacks, "utcnow", lambda: NOW)

    class EarlyFailure(CountingSender):
        async def send_voucher_template(self, **kwargs):
            reply = await super().send_voucher_template(**kwargs)
            code = 131026 if history == "permanent" else 131000
            await _receipt(session_maker, monkeypatch, "failed", at=None, code=code)
            return reply

    sender = EarlyFailure(answers=[accepted(MESSAGE)])
    if manual:
        batch, reader = await _ready(session_maker, slots=[{"state": "delivered"}])
        await _run(session_maker, batch_id=batch, reader=reader, sender=sender)
    else:
        _, carrier, _ = await authorize(session_maker)
        carrier.sender_obj = sender
        assert await scheduled_dispatch.run_due_once(
            session_maker, transports=carrier, now=lambda: NOW + timedelta(seconds=2)
        )
    assert sender.count == 1
    async with session_maker.begin() as db:
        send = await db.scalar(select(Send).where(Send.provider_message_id == MESSAGE))
        fact = await db.scalar(select(Callback).where(Callback.send_id == send.id))
        assert fact.match_state == "confirmed" and fact.route_proven
        assert fact.event_at is None and fact.observed_at == NOW
        assert fact.evidence["awaiting_binding"] is True
        assert send.failed_at == fact.updated_at == send.answered_at
        assert send.failed_at != fact.observed_at
        if history == "without_binding_marker":
            fact.evidence = {"source": "status_callback"}
        elif history == "different_projection":
            send.failed_at += timedelta(microseconds=1)
    if history == "later_read":
        # A binding time identifies a fact, but cannot order a failure against a read.
        await _receipt(session_maker, monkeypatch, "read", at=NOW + timedelta(seconds=4))
    await _next(session_maker, expected, ui_client, monkeypatch)


@pytest.mark.parametrize(
    ("manual", "signed_repeat", "retained", "expected"),
    [
        (True, False, False, SENT),
        (True, True, True, PERMANENT),
        (True, True, False, UNCERTAIN),
        (False, True, False, UNCERTAIN),
    ],
)
async def test_known_failure_needs_classifiable_evidence(
    session_maker, monkeypatch, ui_client, manual, signed_repeat, retained, expected
):
    await _previous_followup(session_maker, manual)
    with monkeypatch.context() as patch:
        _pre_upgrade_inbox(patch)
        await _receipt(session_maker, patch, "failed", signed=False)
        if signed_repeat:
            repeat_id = await _receipt(session_maker, patch, "failed", version=2)
            if not retained:
                await _forget_envelope(session_maker, repeat_id)
    async with session_maker() as session:
        send = await session.scalar(select(Send).where(Send.provider_message_id == MESSAGE))
        assert send.status == ("failed" if signed_repeat else "accepted")
        assert (send.failed_at is not None) == signed_repeat
        assert await session.scalar(select(Callback.authenticity).where(Callback.send_id == send.id)) == "unverified"
    await _next(session_maker, expected, ui_client, monkeypatch)


@pytest.mark.parametrize(
    ("kind", "extra_delivery", "retained"),
    [("read", False, False), ("read", True, False), ("delivered", False, False), ("read", True, True)],
)
async def test_each_projected_success_participates_in_the_failure_order(
    session_maker, monkeypatch, ui_client, kind, extra_delivery, retained
):
    await _previous_followup(session_maker, True)
    with monkeypatch.context() as patch:
        _pre_upgrade_inbox(patch)
        await _receipt(session_maker, patch, "failed", code=131000)
        for signed in (False, True):
            repeat_id = await _receipt(
                session_maker, patch, kind, signed=signed, at=NOW - timedelta(seconds=2), version=int(signed)
            )
        if extra_delivery:
            await _receipt(session_maker, patch, "delivered", at=NOW + timedelta(seconds=2))
    if not retained:
        await _forget_envelope(session_maker, repeat_id)
    await _next(session_maker, UNCERTAIN, ui_client, monkeypatch)


@pytest.mark.parametrize(
    ("code", "success_offset", "expected"),
    [
        (131000, 1, SENT),
        (131026, 1, PERMANENT),
        (131000, 0, UNCERTAIN),
        (131000, -1, UNCERTAIN),
        (131000, None, UNCERTAIN),
    ],
)
async def test_order_spans_older_and_current_inbox_workers(
    session_maker, monkeypatch, ui_client, code, success_offset, expected
):
    await _previous_followup(session_maker, True)
    with monkeypatch.context() as patch:
        _pre_upgrade_inbox(patch)
        success_at = NOW + timedelta(seconds=success_offset) if success_offset is not None else None
        for signed in (False, True):
            await _receipt(session_maker, patch, "read", signed=signed, at=success_at, version=int(signed))
    await _receipt(session_maker, monkeypatch, "failed", code=code)
    async with session_maker() as session:
        initial_reason = await session.scalar(select(Callback.reason_code).where(Callback.kind == "failed"))
        assert initial_reason == "failed_and_success_order_unknown"
    await _next(session_maker, expected, ui_client, monkeypatch)
    async with session_maker() as session:
        assert await session.scalar(select(Callback.reason_code).where(Callback.kind == "failed")) == initial_reason


@pytest.mark.parametrize(
    ("envelopes", "independent_veto", "expected"),
    [(256, False, UNCERTAIN), (257, False, UNCERTAIN), (257, True, PERMANENT)],
)
async def test_related_journal_limit_preserves_only_an_independent_veto(
    session_maker, monkeypatch, ui_client, envelopes, independent_veto, expected
):
    await _previous_followup(session_maker, True)
    other_message = "wamid.separate.voucher"
    if independent_veto:
        other_batch, _ = await seed_source_batch(
            session_maker,
            slots=[{"state": "delivered", "reuse_card": True, "booking_uuid": person(26)["booking_uuid"]}],
            period_start=PERIOD_START - timedelta(days=62),
            period_end=PERIOD_END - timedelta(days=62),
        )
        _, carrier, sender = await authorize(session_maker, batch_id=other_batch)
        sender.answers = [accepted(other_message)]
        assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
        assert sender.count == 1
    with monkeypatch.context() as patch:
        _pre_upgrade_inbox(patch)
        await _receipt(session_maker, patch, "failed", code=131026)
        for signed in (False, True):
            await _receipt(
                session_maker, patch, "read", signed=signed, at=NOW - timedelta(seconds=1), version=int(signed)
            )
    for version in range(envelopes - 2):
        await _receipt(session_maker, monkeypatch, "sent", version=version)
    if independent_veto:
        await _receipt(session_maker, monkeypatch, "failed", message=other_message, code=131026)
    await _next(session_maker, expected, ui_client, monkeypatch)
