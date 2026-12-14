"""A busy message's history budget cannot hide another message's permanent veto."""

from copy import deepcopy
from datetime import timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert

from altegio_bot.campaigns.easyweek_voucher_followup import historical_primary_failures, scheduled_dispatch
from altegio_bot.campaigns.easyweek_voucher_production import delivery_evidence
from altegio_bot.models import whatsapp_status_keys_v1 as keys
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
from altegio_bot.tests.test_easyweek_scheduled_history_completeness import (
    _more_envelopes,
    _receipt,
    _sent_history,
    _signed_journal_counts,
)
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
from altegio_bot.tests.test_easyweek_scheduled_status_backlog import payload
from altegio_bot.tests.test_whatsapp_consent_ledger import CaptureProvider, _ingest, _process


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
        if many_ledger_facts:
            # Each unsigned failure contributes a distinct local fact.
            for index in range(a_count - 1):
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
        elif limit == 256:
            await _sent_history(session_maker, old, a, a_count - 1)
            assert await _signed_journal_counts(session_maker, a) == {a: a_count}
        else:
            for index in range(a_count - 1):
                await _receipt(session_maker, old, "sent", message=a, version=index)

    if primary:
        assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
        await assert_report(session_maker, monkeypatch, ui_client, batch, sender, *expected)
    else:
        await _next(session_maker, expected, ui_client, monkeypatch)


async def _spelled(db, patch, statuses):
    """One signed envelope whose statuses are written exactly as given."""
    envelope = payload(statuses[0][0], "sent")
    value = envelope["entry"][0]["changes"][0]["value"]
    value["statuses"] = []
    for index, (message, spelling, code, recipient) in enumerate(statuses):
        status = payload(message, "failed" if code else "sent", recipient=recipient)["entry"][0]["changes"][0]["value"][
            "statuses"
        ][0]
        status["status"] = spelling
        status["timestamp"] = str(int(NOW.timestamp()))
        status["pricing"] = {"envelope_version": 90 + index}
        if code:
            status["errors"] = [{"code": code, "title": "Recipient unavailable"}]
        else:
            status.pop("errors", None)
        value["statuses"].append(status)
    reply = await _ingest(db, envelope, signed=True, monkeypatch=patch)
    assert reply.status_code == 200 and not reply.json()["ignored"]
    event_id = reply.json()["id"]
    await _process(db, CaptureProvider(), event_id)
    return event_id


@pytest.mark.parametrize("spelling", ["sent", "SENT", " sent ", "\u00a0Sent\u2003"])
async def test_a_neutral_status_is_recognised_as_the_handler_normalises_it(
    session_maker, monkeypatch, ui_client, spelling
):
    """The same bytes must decide the same way on both sides of the boundary.

    An envelope that only reports a neutral status for a message proves nothing
    about it, so it is not charged against that message's share of the budget.
    The handler decides that after stripping and lowercasing the status, and the
    journal query has to agree — otherwise an odd spelling takes the share that
    an independently provable veto needed, and the position waits instead.
    """
    monkeypatch.setattr(historical_primary_failures, "MAX_HISTORICAL_FACTS", 4)
    await _previous_followup(session_maker, True)
    a, b = MESSAGE, "wamid.separate.permanent"
    foreign = person(2)["phone"]
    prior = await _older_batch(session_maker, offset=2, state="delivered")
    _, carrier, sender = await authorize(session_maker, batch_id=prior)
    sender.answers = [accepted(b)]
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)

    with monkeypatch.context() as old:
        _pre_upgrade_inbox(old)
        for message in (a, b):
            await _receipt(session_maker, old, "failed", message=message, signed=False, code=131026)
        # B's own exact signed repeat is the one independently provable veto.
        await _receipt(session_maker, old, "failed", message=b, code=131026, version=2)
        # Three envelopes report a failure of A to somebody else, so they prove
        # nothing about A and yet are its own share of the budget. The first of
        # them also mentions B neutrally, which is no proof about B at all.
        await _spelled(session_maker, old, [(a, "failed", 131026, foreign), (b, spelling, None, None)])
        for version in range(2):
            await _receipt(session_maker, old, "failed", message=a, code=131026, recipient=foreign, version=3 + version)
        for extra in ("sent", spelling):
            await _spelled(session_maker, old, [(b, extra, None, None)])
    await _next(session_maker, PERMANENT, ui_client, monkeypatch)


@pytest.mark.parametrize("mention", ["deleted", "sent"])
async def test_the_overflow_size_of_a_history_counts_only_handled_statuses(
    session_maker, monkeypatch, ui_client, mention
):
    """A budget's worth of envelopes that say nothing the handler reads.

    Each of them reports a status for A that the webhook handler never
    processes, beside a neutral note about B. None of them belongs to A's
    history, and A's own history is one exact signed repeat of its permanent
    failure. The size query counted them anyway, by the hashed identifier key
    alone — which carries every status identifier a payload mentions, whatever
    status stood beside it — and declared that one-envelope history too large
    to read. A real ``sent`` for A does belong to A's history and still counts.
    """
    budget = historical_primary_failures.MAX_HISTORICAL_FACTS
    await _previous_followup(session_maker, True)
    a, b = MESSAGE, "wamid.separate.transient"
    prior = await _older_batch(session_maker, offset=2, state="delivered")
    _, carrier, sender = await authorize(session_maker, batch_id=prior)
    sender.answers = [accepted(b)]
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)

    with monkeypatch.context() as old:
        _pre_upgrade_inbox(old)
        for message, code in ((a, 131026), (b, 131000)):
            await _receipt(session_maker, old, "failed", message=message, signed=False, code=code)
        # A's whole own history is this one exact signed repeat of its failure.
        await _receipt(session_maker, old, "failed", message=a, code=131026, version=2)
        mixed = await _spelled(session_maker, old, [(a, mention, None, None), (b, "sent", None, None)])
        await _more_envelopes(session_maker, mixed, budget - 1)
        # B's own neutral traffic is what makes the shared journal read overflow.
        neutral = await _receipt(session_maker, old, "sent", message=b, version=3)
        await _more_envelopes(session_maker, neutral, budget)
    async with session_maker() as db:
        mentions = dict(
            (
                await db.execute(
                    text(
                        "SELECT m, (SELECT count(*) FROM whatsapp_events WHERE "
                        + keys.SIGNED_PROCESSED
                        + " AND wa_status_id_keys_v1(payload) && ARRAY[md5(m)]) "
                        "FROM unnest(CAST(:ids AS text[])) AS m"
                    ),
                    {"ids": [a, b]},
                )
            ).all()
        )
    # What the hashed key counts: every envelope that so much as names them.
    assert [mentions[a], mentions[b]] == [budget + 1, 2 * budget + 1]
    await _next(session_maker, PERMANENT if mention == "deleted" else UNCERTAIN, ui_client, monkeypatch)


async def _loose_statuses(db, patch, *, loose, array, version, bare):
    """One signed envelope: a bare ``statuses`` object, and a proper array.

    Meta's documented shape is an array, and :func:`extract_statuses` walks
    arrays and ignores anything else. A bare object is not one.
    """
    envelope = payload(array, "sent")
    change = envelope["entry"][0]["changes"][0]
    change["value"]["statuses"][0]["timestamp"] = str(int(NOW.timestamp()))
    change["value"]["statuses"][0]["pricing"] = {"envelope_version": version}
    alone = deepcopy(payload(loose, "failed")["entry"][0]["changes"][0])
    status = alone["value"]["statuses"][0]
    status["timestamp"] = str(int(NOW.timestamp()))
    status["pricing"] = {"envelope_version": version}
    status["errors"] = [{"code": 131026, "title": "Recipient unavailable"}]
    alone["value"]["statuses"] = status if bare else [status]
    envelope["entry"][0]["changes"].insert(0, alone)
    reply = await _ingest(db, envelope, signed=True, monkeypatch=patch)
    assert reply.status_code == 200 and not reply.json()["ignored"]
    event_id = reply.json()["id"]
    await _process(db, CaptureProvider(), event_id)
    return event_id


@pytest.mark.parametrize("shape", ["bare_object", "array"])
async def test_a_history_counts_only_the_statuses_the_handler_can_read(session_maker, monkeypatch, ui_client, shape):
    """A budget's worth of envelopes whose statuses are not in a list.

    Each of them carries a bare ``statuses`` object naming A beside a proper
    array naming B. The handler reads arrays, so none of these envelopes
    belongs to A's history or can speak for anything about it; A's own history
    is one exact signed repeat of its permanent failure. Lax JSON path matching
    unwrapped the bare object anyway, in both the size query and the evidence
    probe, and declared that one-envelope history too large to read. The same
    statuses in a proper array do belong to A's history and still count.
    """
    budget = historical_primary_failures.MAX_HISTORICAL_FACTS
    await _previous_followup(session_maker, True)
    a, b = MESSAGE, "wamid.separate.shaped"
    prior = await _older_batch(session_maker, offset=2, state="delivered")
    _, carrier, sender = await authorize(session_maker, batch_id=prior)
    sender.answers = [accepted(b)]
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)

    with monkeypatch.context() as old:
        _pre_upgrade_inbox(old)
        for message, code in ((a, 131026), (b, 131000)):
            await _receipt(session_maker, old, "failed", message=message, signed=False, code=code)
        # A's whole own history is this one exact signed repeat of its failure.
        await _receipt(session_maker, old, "failed", message=a, code=131026, version=2)
        shaped = await _loose_statuses(session_maker, old, loose=a, array=b, version=4, bare=shape == "bare_object")
        await _more_envelopes(session_maker, shaped, budget - 1)
        # B's own neutral traffic is what makes the shared journal read overflow.
        neutral = await _receipt(session_maker, old, "sent", message=b, version=3)
        await _more_envelopes(session_maker, neutral, budget)
    async with session_maker() as db:
        mentions = dict(
            (
                await db.execute(
                    text(
                        "SELECT m, (SELECT count(*) FROM whatsapp_events WHERE "
                        + keys.SIGNED_PROCESSED
                        + " AND wa_status_id_keys_v1(payload) && ARRAY[md5(m)]) "
                        "FROM unnest(CAST(:ids AS text[])) AS m"
                    ),
                    {"ids": [a, b]},
                )
            ).all()
        )
    # The hashed key counts every envelope that so much as names them, however
    # the status beside the identifier was written.
    assert [mentions[a], mentions[b]] == [budget + 1, 2 * budget + 1]
    await _next(session_maker, PERMANENT if shape == "bare_object" else UNCERTAIN, ui_client, monkeypatch)
