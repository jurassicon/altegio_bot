"""A retained send projection and its signed callbacks must tell a complete story."""

import asyncio
from copy import deepcopy
from datetime import timedelta

import pytest
from sqlalchemy import event, func, select, text
from sqlalchemy.engine import Engine

from altegio_bot.campaigns.easyweek_voucher_followup import callbacks, historical_primary_failures, scheduled_dispatch
from altegio_bot.models import whatsapp_status_keys_v1 as keys
from altegio_bot.models.models import INBOUND_AUTHENTICITY_UNVERIFIED, WhatsAppEvent
from altegio_bot.models.models import EasyWeekVoucherFollowupCallback as Callback
from altegio_bot.models.models import EasyWeekVoucherFollowupSend as Send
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
from altegio_bot.tests.test_easyweek_scheduled_status_backlog import payload
from altegio_bot.tests.test_easyweek_voucher_followup_send import _ready, _run
from altegio_bot.tests.test_whatsapp_consent_ledger import CaptureProvider, _ingest, _process
from altegio_bot.webhooks.whatsapp import _payload_dedupe_key


async def _receipt(db, patch, kind, *, message=MESSAGE, **fields):
    event_id = await _enqueue(db, patch, message, kind, **fields)
    await _process(db, CaptureProvider(), event_id)
    return event_id


async def _mixed_receipt(db, patch, statuses, version):
    """A signed webhook can report several messages in the same change."""
    envelope = payload(*statuses[0])
    records = envelope["entry"][0]["changes"][0]["value"]["statuses"]
    for message, kind in statuses[1:]:
        records.append(payload(message, kind)["entry"][0]["changes"][0]["value"]["statuses"][0])
    for record in records:
        record["timestamp"] = str(int(NOW.timestamp()))
        record["pricing"] = {"envelope_version": version}
        if record["status"] == "failed":
            record["errors"][0]["code"] = 131026
    reply = await _ingest(db, envelope, signed=True, monkeypatch=patch)
    assert reply.status_code == 200 and not reply.json()["ignored"]
    event_id = reply.json()["id"]
    await _process(db, CaptureProvider(), event_id)
    return event_id


async def _forget_envelope(db, event_id):
    # The signed repeat referenced no projection in the old first-write-wins
    # inbox. Its envelope is absent in this historical snapshot.
    async with db.begin() as session:
        await session.delete(await session.get(WhatsAppEvent, event_id))


async def _more_projections(db, table, message, count):
    """An older inbox left a history of unsigned facts this deep about one message.

    The first of them came through the ingress; these are copies of it with
    their own keys and their own earlier instants. What these cases turn on is
    which of several deep histories a bounded lookup chooses to read, not how
    each row was written, and a few hundred webhook deliveries per case would
    buy nothing but minutes.
    """
    async with db.begin() as session:
        row = await session.scalar(
            select(table).where(table.provider_message_id == message).order_by(table.id).limit(1)
        )
        assert row is not None and row.event_at is not None
        skip = {"id", "created_at", "updated_at", "fact_key", "event_at"}
        fields = {
            column.name: getattr(row, column.name) for column in table.__table__.columns if column.name not in skip
        }
        session.add_all(
            table(
                **fields,
                fact_key=f"{index:04x}{row.fact_key[4:]}",
                event_at=row.event_at - timedelta(seconds=index + 1),
            )
            for index in range(count)
        )


async def _more_envelopes(db, template, count, *, first_version=None):
    """A retained signed journal as deep as the lookup's own limit.

    One envelope the ingress verified, copied under its own dedupe keys: these
    cases are about how a bounded journal read divides itself between histories
    of hundreds of envelopes, and each copy says exactly what the original did.
    """
    async with db.begin() as session:
        row = await session.get(WhatsAppEvent, template)
        skip = {"id", "dedupe_key", "payload"}
        fields = {
            column.name: getattr(row, column.name)
            for column in WhatsAppEvent.__table__.columns
            if column.name not in skip
        }
        for index in range(count):
            envelope = deepcopy(row.payload)
            copy_key = f"copy-{template}-{index}"
            version = copy_key if first_version is None else first_version + index
            for change in envelope["entry"][0]["changes"]:
                statuses = change["value"]["statuses"]
                # A webhook's statuses need not be a list for this to copy it.
                for record in statuses if isinstance(statuses, list) else [statuses]:
                    record["pricing"] = {"envelope_version": version}
            dedupe_key = copy_key if first_version is None else _payload_dedupe_key(envelope)
            session.add(WhatsAppEvent(**fields, dedupe_key=dedupe_key, payload=envelope))


async def _sent_history(db, patch, message, count):
    # This message's real "sent" receipt establishes the signed journal entry.
    # Its repeats contribute only distinct envelopes to the lookup budget.
    template = await _receipt(db, patch, "sent", message=message, version=0)
    await _more_envelopes(db, template, count - 1, first_version=1)


async def _older_unsigned_failures(db, patch, message, code, count):
    """Keep each old failure paired with its own processed unsigned webhook."""
    first_at = NOW - timedelta(seconds=1)
    template_id = await _receipt(db, patch, "failed", message=message, signed=False, code=code, at=first_at, version=0)
    async with db.begin() as session:
        template = await session.get(WhatsAppEvent, template_id)
        fact = (await session.scalars(select(Callback).where(Callback.whatsapp_event_id == template_id))).one()
        assert template.status == "processed" and template.inbound_authenticity == INBOUND_AUTHENTICITY_UNVERIFIED
        assert fact.event_at == first_at and fact.authenticity == INBOUND_AUTHENTICITY_UNVERIFIED
        event_fields = {
            column.name: getattr(template, column.name)
            for column in WhatsAppEvent.__table__.columns
            if column.name not in {"id", "dedupe_key", "payload"}
        }
        fact_fields = {
            column.name: getattr(fact, column.name)
            for column in Callback.__table__.columns
            if column.name not in {"id", "fact_key", "event_at", "whatsapp_event_id", "created_at"}
        }
        copies = []
        for index in range(1, count):
            event_at = first_at - timedelta(seconds=index)
            envelope = deepcopy(template.payload)
            status = envelope["entry"][0]["changes"][0]["value"]["statuses"][0]
            status["timestamp"] = str(int(event_at.timestamp()))
            status["pricing"]["envelope_version"] = index
            source = WhatsAppEvent(**event_fields, dedupe_key=_payload_dedupe_key(envelope), payload=envelope)
            copies.append((source, event_at))
        session.add_all(source for source, _ in copies)
        await session.flush()
        session.add_all(
            Callback(
                **fact_fields,
                fact_key=callbacks._fact_key(
                    (
                        fact.kind,
                        message,
                        fact.observed_sender_digest or "none",
                        fact.observed_recipient_digest or "none",
                        event_at.isoformat(),
                        str(code),
                    )
                ),
                event_at=event_at,
                whatsapp_event_id=source.id,
            )
            for source, event_at in copies
        )


async def _signed_journal_counts(db, *messages):
    async with db() as session:
        rows = await session.execute(
            text(
                "SELECT m, (SELECT count(*) FROM whatsapp_events WHERE "
                + keys.SIGNED_PROCESSED
                + " AND wa_status_id_keys_v1(payload) && ARRAY[md5(m)]) "
                "FROM unnest(CAST(:ids AS text[])) AS m"
            ),
            {"ids": list(messages)},
        )
        return dict(rows.all())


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
        # The binding identifies the fact by a LOCAL write, which cannot
        # precede the provider's answer it bound.
        assert send.failed_at == fact.updated_at >= send.answered_at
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
    await _sent_history(session_maker, monkeypatch, MESSAGE, envelopes - 2)
    if independent_veto:
        await _receipt(session_maker, monkeypatch, "failed", message=other_message, code=131026)
    assert await _signed_journal_counts(session_maker, MESSAGE) == {MESSAGE: envelopes}
    await _next(session_maker, expected, ui_client, monkeypatch)


def _old_primary_inbox(patch):
    # The pre-chronology worker kept the first unsigned fact and its event
    # pointer when a signed envelope repeated the same delivery failure.
    from sqlalchemy.dialects.postgresql import insert

    from altegio_bot.campaigns.easyweek_voucher_production import delivery_evidence
    from altegio_bot.models.models import EasyWeekVoucherProductionDeliveryFailure as Failure

    async def old_insert(session, values, *, table=Failure):
        stmt = insert(table).values(**values).on_conflict_do_nothing(index_elements=["fact_key"]).returning(table.id)
        return await session.scalar(stmt)

    patch.setattr(delivery_evidence, "_insert_fact", old_insert)


async def _two_earlier_vouchers(sessions, kind):
    """Two prior vouchers of the same customer, each with one unsigned failure."""
    if kind == "followup":
        await _previous_followup(sessions, True)
        second = "wamid.second.followup"
        batch, _ = await seed_source_batch(
            sessions,
            slots=[{"state": "delivered", "reuse_card": True, "booking_uuid": person(26)["booking_uuid"]}],
            period_start=PERIOD_START - timedelta(days=62),
            period_end=PERIOD_END - timedelta(days=62),
        )
        _, carrier, sender = await authorize(sessions, batch_id=batch)
        sender.answers = [accepted(second)]
        assert await scheduled_dispatch.run_due_once(sessions, transports=carrier, now=lambda: NOW)
        assert sender.count == 1
        return (MESSAGE, second)
    # The branch's one sender and this customer's card, as a first mailing left them.
    await _ready(sessions, slots=[{"state": "delivered"}])
    messages = []
    for days, who in ((62, 93), (93, 94)):
        batch, _ = await seed_source_batch(
            sessions,
            slots=[{"state": "accepted", "reuse_card": True, "booking_uuid": person(who)["booking_uuid"]}],
            period_start=PERIOD_START - timedelta(days=days),
            period_end=PERIOD_END - timedelta(days=days),
        )
        messages.append(f"wamid.b{batch}s1")
    return tuple(messages)


@pytest.mark.parametrize(
    ("kind", "veto_on", "veto_events", "expected"),
    [
        ("followup", 0, 129, PERMANENT),
        ("followup", 1, 129, PERMANENT),
        ("primary", 0, 129, PERMANENT),
        ("primary", 1, 129, PERMANENT),
        ("followup", 0, 257, UNCERTAIN),
    ],
)
async def test_each_independently_readable_history_keeps_its_own_veto(
    session_maker, monkeypatch, ui_client, kind, veto_on, veto_events, expected
):
    """Two prior vouchers whose journals do not both fit the shared budget.

    One of them carries 128 neutral envelopes and one exact signed permanent
    failure, so its own complete history is independently verifiable within the
    budget. Splitting the budget between them dropped exactly that history and
    left a proven veto unaccounted for, whichever of the two held it. A history
    that does not fit on its own is still uncertain.
    """
    messages = await _two_earlier_vouchers(session_maker, kind)
    veto, quiet = messages[veto_on], messages[1 - veto_on]
    with monkeypatch.context() as patch:
        if kind == "followup":
            _pre_upgrade_inbox(patch)
        else:
            _old_primary_inbox(patch)
        for message in messages:
            await _receipt(session_maker, patch, "failed", message=message, signed=False, code=131026)
        await _receipt(session_maker, patch, "failed", message=veto, code=131026, version=2)
    await _sent_history(session_maker, monkeypatch, veto, veto_events - 1)
    await _sent_history(session_maker, monkeypatch, quiet, 128)
    assert await _signed_journal_counts(session_maker, veto, quiet) == {veto: veto_events, quiet: 128}
    await _next(session_maker, expected, ui_client, monkeypatch)


@pytest.mark.parametrize("kind", ["followup", "primary"])
@pytest.mark.parametrize(
    ("removed", "expected"),
    [
        ("other_voucher", PERMANENT),
        ("own_proof", UNCERTAIN),
        ("shared_envelope", UNCERTAIN),
        ("other_mixed_neutral", PERMANENT),
        ("own_mixed_neutral", UNCERTAIN),
    ],
)
async def test_retention_between_the_two_journal_reads_is_judged_per_message(
    session_maker, monkeypatch, ui_client, kind, removed, expected
):
    """The claim reads the journal in two steps, in READ COMMITTED.

    Its transaction waits for locks, so a signed repeat can land after the
    proof and be read here for the first time — and an envelope can be retained
    away between selecting the IDs and reading their contents. Losing one makes
    the messages THAT envelope accounted for unprovable, and only those:
    treating the whole lookup as unreadable threw away a signed permanent
    failure still on disk. Losing the proof of the message under decision, or an
    envelope that spoke for both, still waits.
    """
    veto, quiet = await _two_earlier_vouchers(session_maker, kind)
    if removed in {"other_mixed_neutral", "own_mixed_neutral"}:
        monkeypatch.setattr(historical_primary_failures, "MAX_HISTORICAL_FACTS", 4)
    landed, claiming, removed_between = asyncio.Event(), asyncio.Event(), asyncio.Event()
    victim = None

    async def arrives_while_the_claim_waits():
        nonlocal victim
        with monkeypatch.context() as patch:
            if kind == "followup":
                _pre_upgrade_inbox(patch)
            else:
                _old_primary_inbox(patch)
            for message in (veto, quiet):
                await _receipt(session_maker, patch, "failed", message=message, signed=False, code=131026)
            if removed == "shared_envelope":
                victim = await _mixed_receipt(session_maker, patch, [(veto, "failed"), (quiet, "sent")], 7)
            elif removed in {"other_mixed_neutral", "own_mixed_neutral"}:
                await _receipt(session_maker, patch, "failed", message=veto, code=131026, version=2)
                target = quiet if removed == "other_mixed_neutral" else veto
                victim = await _mixed_receipt(
                    session_maker, patch, [(target, "sent"), ("wamid.unrelated", "delivered")], 7
                )
                for version in range(3):
                    await _receipt(session_maker, patch, "sent", message=quiet, version=version)
            else:
                proof = await _receipt(session_maker, patch, "failed", message=veto, code=131026, version=2)
                neighbour = await _receipt(session_maker, patch, "sent", message=quiet, version=2)
                victim = proof if removed == "own_proof" else neighbour
        landed.set()

    def around_the_claim(connection, cursor, statement, params, context, many):
        # The claim is the first non-probing admission lock of the pass, and
        # nothing external runs under it.
        if "pg_advisory_xact_lock" in statement and not claiming.is_set():
            claiming.set()
            connection.connection.dbapi_connection.run_async(lambda driver: arrives_while_the_claim_waits())
        journal = keys.SIGNED_PROCESSED in statement and "wa_status_id_keys_v1(payload) &&" in statement
        if journal and landed.is_set() and not removed_between.is_set():
            removed_between.set()
            connection.connection.dbapi_connection.run_async(lambda driver: _forget_envelope(session_maker, victim))

    event.listen(Engine, "after_cursor_execute", around_the_claim)
    try:
        await _next(session_maker, expected, ui_client, monkeypatch)
    finally:
        event.remove(Engine, "after_cursor_execute", around_the_claim)
    assert landed.is_set() and removed_between.is_set()
    async with session_maker() as db:
        assert await db.get(WhatsAppEvent, victim) is None


@pytest.mark.parametrize("records", ["journal", "projection"])
async def test_history_budget_is_shared_across_a_recipient_s_prior_messages(
    session_maker, monkeypatch, ui_client, records
):
    """An overflow may still veto, without loading a budget per message."""
    veto, transient = await _two_earlier_vouchers(session_maker, "followup")
    budget = 4
    with monkeypatch.context() as patch:
        _pre_upgrade_inbox(patch)
        for message, code in ((veto, 131026), (transient, 131000)):
            for signed in (False, True):
                await _receipt(
                    session_maker, patch, "failed", message=message, code=code, signed=signed, version=int(signed)
                )
            for i in range(2):
                if records == "projection":
                    await _receipt(
                        session_maker,
                        patch,
                        "failed",
                        message=message,
                        signed=False,
                        code=code,
                        at=NOW - timedelta(seconds=i + 1),
                        version=i + 2,
                    )
                else:
                    await _receipt(session_maker, patch, "sent", message=message, version=i + 2)
    monkeypatch.setattr(historical_primary_failures, "MAX_HISTORICAL_FACTS", budget)
    load_counts = []
    projection_lengths = []
    signed_repeats = historical_primary_failures._signed_repeats
    projection_rows = historical_primary_failures._projection_rows

    async def count_loaded(*args):
        loaded = []

        def record_load(obj, context):
            loaded.append(obj.id)

        event.listen(WhatsAppEvent, "load", record_load)
        try:
            return await signed_repeats(*args)
        finally:
            event.remove(WhatsAppEvent, "load", record_load)
            load_counts.append(len(loaded))

    async def count_projections(*args):
        rows, complete = await projection_rows(*args)
        projection_lengths.append(len(rows))
        return rows, complete

    monkeypatch.setattr(historical_primary_failures, "_signed_repeats", count_loaded)
    monkeypatch.setattr(historical_primary_failures, "_projection_rows", count_projections)
    await _next(session_maker, PERMANENT, ui_client, monkeypatch)
    assert 0 < max(load_counts) <= budget
    assert 0 < max(projection_lengths) <= budget


@pytest.mark.parametrize(("budget", "second_target"), [(256, False), (8, True)])
async def test_mixed_envelopes_only_charge_each_message_for_its_own_evidence(
    session_maker, monkeypatch, ui_client, budget, second_target
):
    quiet, veto = await _two_earlier_vouchers(session_maker, "primary")
    with monkeypatch.context() as patch:
        _old_primary_inbox(patch)
        for message in (quiet, veto):
            await _receipt(session_maker, patch, "failed", message=message, signed=False, code=131026)
        companion = quiet if second_target else "wamid.unrelated"
        await _mixed_receipt(session_maker, patch, [(companion, "sent"), ("\u202f" + veto + "\x1c", "failed")], 7)
    for message in (quiet, veto):
        statuses = [(message, "sent"), ("wamid.another", "delivered")]
        template = await _mixed_receipt(session_maker, monkeypatch, statuses, 0)
        if budget == historical_primary_failures.MAX_HISTORICAL_FACTS:
            # Only pricing varies: every envelope reports the very same foreign delivery.
            await _more_envelopes(session_maker, template, budget // 2 - 1, first_version=1)
        else:
            for version in range(1, budget // 2):
                await _mixed_receipt(session_maker, monkeypatch, statuses, version)
    assert await _signed_journal_counts(session_maker, quiet, veto, "wamid.another") == {
        quiet: budget // 2 + int(second_target),
        veto: budget // 2 + 1,
        "wamid.another": budget,
    }
    monkeypatch.setattr(historical_primary_failures, "MAX_HISTORICAL_FACTS", budget)
    await _next(session_maker, PERMANENT, ui_client, monkeypatch)


async def _extra_projection(db, message):
    """Another transaction stores one more unverified fact about this message."""
    async with db.begin() as session:
        row = await session.scalar(
            select(Callback).where(Callback.provider_message_id == message).order_by(Callback.id).limit(1)
        )
        skip = {"id", "created_at", "updated_at", "fact_key", "event_at"}
        clone = Callback(**{c.name: getattr(row, c.name) for c in Callback.__table__.columns if c.name not in skip})
        clone.fact_key = "race" + row.fact_key[4:]
        clone.event_at = row.event_at - timedelta(seconds=900)
        session.add(clone)


@pytest.mark.parametrize("arrives", ["before_the_sample", "between_the_reads"])
@pytest.mark.parametrize("own_history", ["readable", "too_long"])
async def test_a_projection_stored_between_the_two_reads_cannot_discard_another_history(
    session_maker, monkeypatch, ui_client, arrives, own_history
):
    """At the limit, one unrelated fact must not unprove somebody else's veto.

    The claim reads this in READ COMMITTED while holding its locks, so another
    transaction can store a projection between the compact sample that decides
    which histories are worth reading and the read that fetches them. Fetching
    the predicate again let that unrelated row push the transfer over the
    budget, and the independently provable permanent failure went with it. A
    history that does not fit on its own is still uncertain either way.
    """
    budget = 8
    monkeypatch.setattr(historical_primary_failures, "MAX_HISTORICAL_FACTS", budget)
    quiet, veto = await _two_earlier_vouchers(session_maker, "followup")
    claiming, landed, stored = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def arrives_while_the_claim_waits():
        with monkeypatch.context() as patch:
            _pre_upgrade_inbox(patch)
            for index in range(budget - 1):
                await _receipt(
                    session_maker,
                    patch,
                    "failed",
                    message=quiet,
                    signed=False,
                    code=131000,
                    at=NOW - timedelta(seconds=index + 1),
                    version=index,
                )
            for index in range(budget + 1 if own_history == "too_long" else 1):
                await _receipt(
                    session_maker,
                    patch,
                    "failed",
                    message=veto,
                    signed=False,
                    code=131026,
                    at=NOW - timedelta(seconds=index + 1),
                    version=index,
                )
            # The one exact signed repeat, on the oldest of the veto's own facts.
            await _receipt(
                session_maker, patch, "failed", message=veto, code=131026, at=NOW - timedelta(seconds=1), version=99
            )
        if arrives == "before_the_sample":
            await _extra_projection(session_maker, quiet)
        landed.set()

    def around_the_claim(connection, cursor, statement, params, context, many):
        # The claim is the first non-probing admission lock of the pass.
        if "pg_advisory_xact_lock" in statement and not claiming.is_set():
            claiming.set()
            connection.connection.dbapi_connection.run_async(lambda driver: arrives_while_the_claim_waits())
        compact = "easyweek_voucher_followup_callbacks.meta_error_code" in statement and "IN (" not in statement
        if arrives == "between_the_reads" and compact and landed.is_set() and not stored.is_set():
            stored.set()
            connection.connection.dbapi_connection.run_async(lambda driver: _extra_projection(session_maker, quiet))

    event.listen(Engine, "after_cursor_execute", around_the_claim)
    try:
        await _next(session_maker, UNCERTAIN if own_history == "too_long" else PERMANENT, ui_client, monkeypatch)
    finally:
        event.remove(Engine, "after_cursor_execute", around_the_claim)
    assert landed.is_set() and stored.is_set() == (arrives == "between_the_reads")


async def _previous_followups(sessions, ids):
    """Prior follow-ups of the same customer, with exactly these message IDs."""
    await _ready(sessions, slots=[{"state": "delivered"}])
    for offset, message in enumerate(ids, start=2):
        batch, _ = await seed_source_batch(
            sessions,
            slots=[{"state": "delivered", "reuse_card": True, "booking_uuid": person(40 + offset)["booking_uuid"]}],
            period_start=PERIOD_START - timedelta(days=31 * offset),
            period_end=PERIOD_END - timedelta(days=31 * offset),
        )
        _, carrier, sender = await authorize(sessions, batch_id=batch)
        sender.answers = [accepted(message)]
        assert await scheduled_dispatch.run_due_once(sessions, transports=carrier, now=lambda: NOW)
        assert sender.count == 1


@pytest.mark.parametrize("records", ["projection", "journal"])
@pytest.mark.parametrize("veto_first", [True, False])
async def test_the_readable_history_of_a_provable_veto_is_chosen_whichever_id_it_is(
    session_maker, monkeypatch, ui_client, records, veto_first
):
    """Three prior vouchers overflow the shared lookup; one of them can be read.

    Local projections of 171/171/171 and signed journals of 341/86/86 both
    exceed the budget together, and in both the exact signed 131026 sits on an
    ID whose own history fits. Asking whether a history fits an equal share, and
    then granting one guessed favourite a full probe, made the answer depend on
    which identifier happened to sort first — and a decoy with the same
    permanent code and no signed envelope at all won that comparison.
    """
    veto = "wamid.a.veto" if veto_first else "wamid.z.veto"
    decoy = "wamid.z.decoy" if veto_first else "wamid.a.decoy"
    large = "wamid.m.large"
    await _previous_followups(session_maker, (veto, decoy, large))
    with monkeypatch.context() as patch:
        _pre_upgrade_inbox(patch)
        if records == "projection":
            for message, code in ((veto, 131026), (decoy, 131026), (large, 131000)):
                await _older_unsigned_failures(session_maker, patch, message, code, 171)
            await _receipt(
                session_maker, patch, "failed", message=veto, code=131026, at=NOW - timedelta(seconds=1), version=500
            )
        else:
            for message, code in ((veto, 131026), (decoy, 131026), (large, 131000)):
                await _receipt(session_maker, patch, "failed", message=message, signed=False, code=code)
            await _receipt(session_maker, patch, "failed", message=veto, code=131026, version=500)
            for message, envelopes in ((veto, 85), (decoy, 86), (large, 341)):
                await _sent_history(session_maker, patch, message, envelopes)
    journals = await _signed_journal_counts(session_maker, veto, decoy, large)
    async with session_maker() as db:
        facts = dict(
            (
                await db.execute(
                    select(Callback.provider_message_id, func.count()).group_by(Callback.provider_message_id)
                )
            ).all()
        )
        if records == "projection":
            unsigned_sources = dict(
                (
                    await db.execute(
                        select(Callback.provider_message_id, func.count(func.distinct(Callback.whatsapp_event_id)))
                        .join(WhatsAppEvent, WhatsAppEvent.id == Callback.whatsapp_event_id)
                        .where(
                            Callback.authenticity == INBOUND_AUTHENTICITY_UNVERIFIED,
                            WhatsAppEvent.inbound_authenticity == INBOUND_AUTHENTICITY_UNVERIFIED,
                            WhatsAppEvent.status == "processed",
                        )
                        .group_by(Callback.provider_message_id)
                    )
                ).all()
            )
    if records == "projection":
        # The signed repeat is the same fact, so it upgrades nothing and adds
        # no row: three histories of 171 unverified projections each.
        assert [facts[m] for m in (veto, decoy, large)] == [171, 171, 171]
        assert unsigned_sources == {message: 171 for message in (veto, decoy, large)}
        assert [journals[m] for m in (veto, decoy, large)] == [1, 0, 0]
    else:
        assert [journals[m] for m in (veto, decoy, large)] == [86, 86, 341]
        assert [facts[m] for m in (veto, decoy, large)] == [1, 1, 1]
    await _next(session_maker, PERMANENT, ui_client, monkeypatch)


@pytest.mark.parametrize("stored", ["between_the_limit_and_twice_it", "above_twice_the_limit"])
@pytest.mark.parametrize("veto_first", [True, False])
async def test_an_overflowing_projection_reads_the_history_a_signed_failure_speaks_for(
    session_maker, monkeypatch, ui_client, stored, veto_first
):
    """Three prior vouchers whose stored projections exceed the 256 full rows.

    Two of them carry an old unsigned fact with the same permanent code, and
    only one of those has a retained signed envelope that reports a failure for
    that exact message. The decoy's own envelope reports a ``sent``, which
    proves no failure at all. Below twice the limit the overflow was not even
    noticed, and above it the preference was granted to any message a signed
    envelope so much as mentioned, so both comparisons came down to which
    identifier happened to sort first.
    """
    each = 150 if stored == "between_the_limit_and_twice_it" else 200
    budget = historical_primary_failures.MAX_HISTORICAL_FACTS
    veto = "wamid.a.veto" if veto_first else "wamid.z.veto"
    decoy = "wamid.z.decoy" if veto_first else "wamid.a.decoy"
    quiet = "wamid.m.quiet"
    await _previous_followups(session_maker, (veto, decoy, quiet))
    with monkeypatch.context() as patch:
        _pre_upgrade_inbox(patch)
        for message, code in ((veto, 131026), (decoy, 131026), (quiet, 131000)):
            await _receipt(
                session_maker, patch, "failed", message=message, signed=False, code=code, at=NOW - timedelta(seconds=1)
            )
            await _more_projections(session_maker, Callback, message, each - 1)
        # One exact signed repeat, on the oldest of the veto's own facts.
        await _receipt(
            session_maker, patch, "failed", message=veto, code=131026, at=NOW - timedelta(seconds=1), version=500
        )
        # The decoy's own signed envelope says the message was sent.
        await _receipt(session_maker, patch, "sent", message=decoy, version=501)
    async with session_maker() as db:
        facts = dict(
            (
                await db.execute(
                    select(Callback.provider_message_id, func.count())
                    .where(Callback.authenticity == "unverified")
                    .group_by(Callback.provider_message_id)
                )
            ).all()
        )
    assert [facts[m] for m in (veto, decoy, quiet)] == [each] * 3
    assert each <= budget < 3 * each and (3 * each > 2 * budget) == (stored == "above_twice_the_limit")
    await _next(session_maker, PERMANENT, ui_client, monkeypatch)


@pytest.mark.parametrize(
    ("sizes", "retires", "expected"),
    [
        ((171, 171, 171), False, PERMANENT),
        ((170, 170, 170), False, PERMANENT),
        ((257, 128, 128), False, UNCERTAIN),
        ((171, 171, 171), True, UNCERTAIN),
    ],
    ids=["three_at_171", "three_at_170", "one_history_over_the_limit", "proof_retired_between_the_reads"],
)
async def test_an_overflowing_journal_is_re_read_one_history_at_a_time(
    session_maker, monkeypatch, ui_client, sizes, retires, expected
):
    """Three prior vouchers whose signed journals fill the shared read exactly.

    Each history fits the budget on its own, and one of them carries the exact
    signed 131026 that accounts for its unsigned fact. Re-reading all three in
    one statement hit the bound that had truncated the first read, so every
    history was declared unreadable and a proven veto went with them — while
    three histories one envelope smaller were still read in full. A history
    that genuinely exceeds the limit stays uncertain, and so does one whose own
    proof is retained away between the two reads.
    """
    messages = ("wamid.m.veto", "wamid.m.second", "wamid.m.third")
    veto = messages[0]
    proof = None
    await _previous_followups(session_maker, messages)

    async def history_lands():
        nonlocal proof
        with monkeypatch.context() as patch:
            _pre_upgrade_inbox(patch)
            for message, code in zip(messages, (131026, 131000, 131000)):
                await _receipt(session_maker, patch, "failed", message=message, signed=False, code=code)
            proof = await _receipt(session_maker, patch, "failed", message=veto, code=131026, version=500)
            for message, size in zip(messages, sizes):
                neutral = await _receipt(session_maker, patch, "sent", message=message, version=600)
                await _more_envelopes(session_maker, neutral, size - (2 if message == veto else 1))

    if not retires:
        await history_lands()
        async with session_maker() as db:
            journals = dict(
                (
                    await db.execute(
                        text(
                            "SELECT m, (SELECT count(*) FROM whatsapp_events WHERE "
                            + keys.SIGNED_PROCESSED
                            + " AND wa_status_id_keys_v1(payload) && ARRAY[md5(m)]) "
                            "FROM unnest(CAST(:ids AS text[])) AS m"
                        ),
                        {"ids": list(messages)},
                    )
                ).all()
            )
        assert [journals[m] for m in messages] == list(sizes)

    landed, claiming, retired = asyncio.Event(), asyncio.Event(), asyncio.Event()

    def around_the_claim(connection, cursor, statement, params, context, many):
        if not retires:
            return
        # Retention has to be observed by the claim, which reads in READ
        # COMMITTED, so this history is only stored once the claim is waiting.
        if "pg_advisory_xact_lock" in statement and not claiming.is_set():
            claiming.set()
            connection.connection.dbapi_connection.run_async(lambda driver: history_lands())
            landed.set()
        if "CROSS JOIN LATERAL" in statement and landed.is_set() and not retired.is_set():
            retired.set()
            connection.connection.dbapi_connection.run_async(lambda driver: _forget_envelope(session_maker, proof))

    event.listen(Engine, "after_cursor_execute", around_the_claim)
    try:
        await _next(session_maker, expected, ui_client, monkeypatch)
    finally:
        event.remove(Engine, "after_cursor_execute", around_the_claim)
    assert landed.is_set() == retires and retired.is_set() == retires
    async with session_maker() as db:
        assert (await db.get(WhatsAppEvent, proof) is None) == retires


@pytest.mark.parametrize("competitor", ["a_transient_code", "a_permanent_code_on_a_foreign_address"])
@pytest.mark.parametrize("veto_first", [True, False])
async def test_a_full_projection_is_read_for_the_failure_its_envelope_can_confirm(
    session_maker, monkeypatch, ui_client, competitor, veto_first
):
    """Three prior vouchers of 150 stored projections each, and room for one.

    Two of them claim a permanent code, and only one of those has a retained
    signed envelope that could confirm its own fact: the decoy's signed failure
    names the exact message, with the same code, for somebody else's address,
    and the exact match the verdict needs compares the route as well. Asking
    only whether SOME failure was reported for the identifier made both of them
    equally worth reading, so the transfer went to whichever identifier sorted
    first and the provable veto was left unread.
    """
    budget = historical_primary_failures.MAX_HISTORICAL_FACTS
    each = 150
    veto = "wamid.a.veto" if veto_first else "wamid.z.veto"
    decoy = "wamid.z.decoy" if veto_first else "wamid.a.decoy"
    quiet = "wamid.m.quiet"
    foreign = person(2)["phone"]
    code = 131000 if competitor == "a_transient_code" else 131026
    await _previous_followups(session_maker, (veto, decoy, quiet))
    with monkeypatch.context() as patch:
        _pre_upgrade_inbox(patch)
        for message, stored in ((veto, 131026), (decoy, code), (quiet, 131000)):
            await _receipt(
                session_maker,
                patch,
                "failed",
                message=message,
                signed=False,
                code=stored,
                at=NOW - timedelta(seconds=1),
            )
            await _more_projections(session_maker, Callback, message, each - 1)
        # One exact signed repeat, on the oldest of the veto's own facts.
        await _receipt(
            session_maker, patch, "failed", message=veto, code=131026, at=NOW - timedelta(seconds=1), version=500
        )
        # The decoy's own signed envelope reports its failure to another address.
        await _receipt(
            session_maker,
            patch,
            "failed",
            message=decoy,
            code=code,
            at=NOW - timedelta(seconds=1),
            recipient=foreign,
            version=501,
        )
    async with session_maker() as db:
        facts = dict(
            (
                await db.execute(
                    select(Callback.provider_message_id, func.count())
                    .where(Callback.authenticity == "unverified")
                    .group_by(Callback.provider_message_id)
                )
            ).all()
        )
    assert [facts[m] for m in (veto, decoy, quiet)] == [each] * 3
    assert each <= budget < 2 * each
    await _next(session_maker, PERMANENT, ui_client, monkeypatch)


@pytest.mark.parametrize("proof_first", [True, False])
async def test_a_journal_history_is_read_for_the_failure_its_envelopes_confirm(
    session_maker, monkeypatch, ui_client, proof_first
):
    """Two prior vouchers whose journals do not both fit the shared budget.

    Both carry an old unsigned fact with the same permanent code. One of them
    has 129 signed envelopes that confirm that exact failure; the other has 129
    signed deliveries, which confirm no failure at all. Preferring every
    identifier that merely claims a permanent code left the choice between the
    two to whichever of them sorted first, and the provable veto was dropped
    with no attempt and no proof.
    """
    budget = historical_primary_failures.MAX_HISTORICAL_FACTS
    each = 129
    proved = "wamid.a.proved" if proof_first else "wamid.z.proved"
    positive = "wamid.z.positive" if proof_first else "wamid.a.positive"
    await _previous_followups(session_maker, (proved, positive))
    with monkeypatch.context() as patch:
        _pre_upgrade_inbox(patch)
        for message in (proved, positive):
            await _receipt(session_maker, patch, "failed", message=message, signed=False, code=131026)
        confirmation = await _receipt(session_maker, patch, "failed", message=proved, code=131026, version=2)
        await _more_envelopes(session_maker, confirmation, each - 1)
        delivery = await _receipt(session_maker, patch, "delivered", message=positive, version=2)
        await _more_envelopes(session_maker, delivery, each - 1)
    async with session_maker() as db:
        journals = dict(
            (
                await db.execute(
                    text(
                        "SELECT m, (SELECT count(*) FROM whatsapp_events WHERE "
                        + keys.SIGNED_PROCESSED
                        + " AND wa_status_id_keys_v1(payload) && ARRAY[md5(m)]) "
                        "FROM unnest(CAST(:ids AS text[])) AS m"
                    ),
                    {"ids": [proved, positive]},
                )
            ).all()
        )
    assert [journals[m] for m in (proved, positive)] == [each, each]
    assert each <= budget < 2 * each
    await _next(session_maker, PERMANENT, ui_client, monkeypatch)


@pytest.mark.parametrize(
    ("retires", "elsewhere", "expected"),
    [
        ("beyond_the_first_sample", False, UNCERTAIN),
        ("inside_the_first_sample", False, UNCERTAIN),
        ("nothing", False, PERMANENT),
        ("beyond_the_first_sample", True, PERMANENT),
    ],
    ids=["beyond_the_first_sample", "inside_the_first_sample", "nothing_retired", "an_independent_veto_survives"],
)
async def test_a_shared_envelope_read_for_one_history_speaks_for_the_others_too(
    session_maker, monkeypatch, ui_client, retires, elsewhere, expected
):
    """The claim re-reads each history on its own, in READ COMMITTED.

    One envelope reports a neutral status for A and the permanent failure of B,
    and the shared compact sample that precedes those reads was already full
    before it. Asked only about the history it was being read for, the envelope
    came back stripped of every other message it reports on — so when it was
    retained away after A's read and before B's, B was decided on a history
    that had silently lost its only proof, and the row actually held was the
    one the envelope had said nothing about. A vanished envelope must hold the
    messages whose decision depended on it, and a separately proven permanent
    failure on another message still excludes the position.
    """
    budget = historical_primary_failures.MAX_HISTORICAL_FACTS
    seen, proved, filler, veto = "wamid.a.seen", "wamid.b.proved", "wamid.c.filler", "wamid.d.veto"
    messages = (seen, proved, filler) + ((veto,) if elsewhere else ())
    late = retires != "inside_the_first_sample"
    await _previous_followups(session_maker, messages)
    shared, sizes = None, {}

    async def history_lands():
        # Retention has to be observed by the claim, which reads in READ
        # COMMITTED, so this history is only stored once the claim is waiting.
        nonlocal shared

        async def shared_envelope(patch):
            return await _mixed_receipt(session_maker, patch, [(proved, "failed"), (seen, "sent")], 7)

        with monkeypatch.context() as patch:
            _pre_upgrade_inbox(patch)
            for message in messages:
                await _receipt(session_maker, patch, "failed", message=message, signed=False, code=131026)
            if elsewhere:
                await _receipt(session_maker, patch, "failed", message=veto, code=131026, version=2)
            if not late:
                shared = await shared_envelope(patch)
            for message, size in ((seen, 200), (proved, 200), (filler, 113)):
                neutral = await _receipt(session_maker, patch, "sent", message=message, version=600)
                await _more_envelopes(session_maker, neutral, size - 1)
            if late:
                shared = await shared_envelope(patch)
        keyed = text(
            keys.SIGNED_PROCESSED
            + " AND wa_status_id_keys_v1(payload) && ARRAY(SELECT md5(m) FROM unnest(CAST(:ids AS text[])) AS m)"
        )
        async with session_maker() as db:
            counted = select(func.count()).select_from(WhatsAppEvent).where(keyed)
            sizes["total"] = await db.scalar(counted, {"ids": list(messages)})
            sizes["before"] = await db.scalar(counted.where(WhatsAppEvent.id < shared), {"ids": list(messages)})

    held, reads, landed, claiming, retired = [], [0], asyncio.Event(), asyncio.Event(), asyncio.Event()
    inner = historical_primary_failures._signed_repeats

    async def recorded(*args):
        reads[0] = 0
        result = await inner(*args)
        held.append(set(result.incomplete_messages))
        return result

    def around_the_claim(connection, cursor, statement, params, context, many):
        if "pg_advisory_xact_lock" in statement and not claiming.is_set():
            claiming.set()
            connection.connection.dbapi_connection.run_async(lambda driver: history_lands())
            landed.set()
        if retires == "nothing" or many or not landed.is_set() or "CROSS JOIN LATERAL" not in statement:
            return
        reads[0] += 1
        # The first journal statement of a lookup is the shared compact sample;
        # the second is the first history read on its own.
        if reads[0] == 2 and not retired.is_set():
            retired.set()
            connection.connection.dbapi_connection.run_async(lambda driver: _forget_envelope(session_maker, shared))

    monkeypatch.setattr(historical_primary_failures, "_signed_repeats", recorded)
    event.listen(Engine, "after_cursor_execute", around_the_claim)
    try:
        await _next(session_maker, expected, ui_client, monkeypatch)
    finally:
        event.remove(Engine, "after_cursor_execute", around_the_claim)
    # The shared read is bounded at twice the budget plus one, and every one of
    # these histories fits the budget on its own.
    assert landed.is_set() and sizes["total"] > 2 * budget + 1
    assert (sizes["before"] >= 2 * budget + 1) == late
    assert retired.is_set() == (retires != "nothing")
    assert (proved in set().union(*held)) == (retires != "nothing")
    async with session_maker() as db:
        assert (await db.get(WhatsAppEvent, shared) is None) == (retires != "nothing")
