"""A busy message's history budget cannot hide another message's permanent veto."""

from datetime import timedelta

import pytest
from sqlalchemy.dialects.postgresql import insert

from altegio_bot.campaigns.easyweek_voucher_followup import historical_primary_failures, scheduled_dispatch
from altegio_bot.campaigns.easyweek_voucher_production import delivery_evidence
from altegio_bot.models.models import EasyWeekVoucherProductionDeliveryFailure as Failure
from altegio_bot.tests.easyweek_voucher_followup_fixtures import (
    NOW,
    PERIOD_END,
    PERIOD_START,
    person,
    seed_source_batch,
)
from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import accepted
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_easyweek_scheduled_history_completeness import _receipt
from altegio_bot.tests.test_easyweek_scheduled_legacy_repeats import (
    MESSAGE,
    PERMANENT,
    SENT,
    UNCERTAIN,
    _next,
    _pre_upgrade_inbox,
    _previous_followup,
)
from altegio_bot.tests.test_easyweek_scheduled_primary_receipt_source import assert_report


async def _older_batch(db, *, offset, state):
    batch, _ = await seed_source_batch(
        db,
        slots=[{"state": state, "reuse_card": True, "booking_uuid": person(24 + offset)["booking_uuid"]}],
        period_start=PERIOD_START - timedelta(days=31 * offset),
        period_end=PERIOD_END - timedelta(days=31 * offset),
    )
    return batch


@pytest.mark.parametrize("primary", [False, True], ids=["followup", "primary"])
@pytest.mark.parametrize(
    ("a_count", "b_history", "limit", "many_ledger_facts", "expected"),
    [
        (255, "exact", 256, False, PERMANENT),
        (256, "exact", 256, False, PERMANENT),
        (4, "contradicted", 4, False, UNCERTAIN),
        # B's own journal is complete within the budget and says the only
        # repeat of its failure is on another route, which §14 disregards. A's
        # is complete too, and its own failure is a classified transient one.
        (4, "foreign_repeat", 4, False, SENT),
        # The same evidence while A's own journal does not fit still waits.
        (5, "foreign_repeat", 4, False, UNCERTAIN),
        (4, "incomplete", 4, False, UNCERTAIN),
        (5, "exact", 4, True, PERMANENT),
        (12, "exact", 4, False, PERMANENT),
        (12, "veto_above_share", 4, False, PERMANENT),
        (12, "exact", 4, True, PERMANENT),
    ],
)
async def test_prior_message_has_its_own_failure_evidence(
    session_maker, monkeypatch, ui_client, primary, a_count, b_history, limit, many_ledger_facts, expected
):
    monkeypatch.setattr(historical_primary_failures, "MAX_HISTORICAL_FACTS", limit)
    if primary:
        # The current voucher may already be scheduled before learning about
        # two earlier messages about the same customer on the same route.
        batch, carrier, sender = await authorize(session_maker)
        a = f"wamid.b{await _older_batch(session_maker, offset=1, state='accepted')}s1"
        b = f"wamid.b{await _older_batch(session_maker, offset=2, state='accepted')}s1"
    else:
        await _previous_followup(session_maker, True)
        a, b = MESSAGE, "wamid.separate.permanent"
        prior = await _older_batch(session_maker, offset=2, state="delivered")
        _, carrier, sender = await authorize(session_maker, batch_id=prior)
        sender.answers = [accepted(b)]
        assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)

    async def keep_first(db, values, *, table=Failure):
        return await db.scalar(
            insert(table).values(**values).on_conflict_do_nothing(index_elements=["fact_key"]).returning(table.id)
        )

    with monkeypatch.context() as old:
        _pre_upgrade_inbox(old)
        old.setattr(delivery_evidence, "_insert_fact", keep_first)
        for message, code in ((a, 131000), (b, 131026)):
            for signed in (False, True):
                # A signed repeat on a different route cannot prove the unsigned failure.
                recipient = person(2)["phone"] if signed and message == b and b_history == "foreign_repeat" else None
                await _receipt(
                    session_maker,
                    old,
                    "failed",
                    message=message,
                    signed=signed,
                    code=code,
                    recipient=recipient,
                    version=1 + int(signed),
                )
        if b_history == "contradicted":
            for signed in (False, True):
                await _receipt(
                    session_maker,
                    old,
                    "read",
                    message=b,
                    signed=signed,
                    at=NOW - timedelta(seconds=1),
                    version=1 + int(signed),
                )
        if b_history == "veto_above_share":
            for version in range(2):
                await _receipt(session_maker, old, "sent", message=b, version=version)
        if b_history == "incomplete":
            for version in range(limit):
                await _receipt(session_maker, old, "sent", message=b, version=version)
        for index in range(a_count - 1):
            if many_ledger_facts:
                # Distinct local facts, as opposed to repeated inbox envelopes.
                await _receipt(
                    session_maker,
                    old,
                    "failed",
                    message=a,
                    signed=False,
                    code=131000,
                    at=NOW - timedelta(seconds=index + 1),
                    version=index,
                )
            else:
                await _receipt(session_maker, old, "sent", message=a, version=index)

    if primary:
        assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
        await assert_report(session_maker, monkeypatch, ui_client, batch, sender, *expected)
    else:
        await _next(session_maker, expected, ui_client, monkeypatch)
