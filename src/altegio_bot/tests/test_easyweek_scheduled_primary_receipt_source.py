"""A primary status counter is historical; a signed receipt on its frozen route is proof."""

from datetime import timedelta

import pytest
from sqlalchemy import delete, event, func, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Engine

from altegio_bot.campaigns.easyweek_voucher_followup import (
    historical_primary_failures,
    scheduled_dispatch,
    scheduled_failures,
)
from altegio_bot.campaigns.easyweek_voucher_production import delivery_evidence, ledger
from altegio_bot.models import whatsapp_status_keys_v1 as keys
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
from altegio_bot.tests.test_easyweek_scheduled_history_completeness import (
    _more_envelopes,
    _old_primary_inbox,
    _receipt,
    _two_earlier_vouchers,
)
from altegio_bot.tests.test_easyweek_scheduled_legacy_repeats import PERMANENT, SENT, UNCERTAIN, _next
from altegio_bot.tests.test_easyweek_scheduled_status_backlog import payload
from altegio_bot.tests.test_whatsapp_consent_ledger import CaptureProvider, _ingest, _process


async def prior_message(session_maker, monkeypatch):
    monkeypatch.setattr(settings, "whatsapp_allowed_phone_number_ids", PHONE_NUMBER_ID)
    previous, _ = await seed_source_batch(
        session_maker,
        slots=[{"state": "accepted", "reuse_card": True, "booking_uuid": person(25)["booking_uuid"]}],
        period_start=PERIOD_START - timedelta(days=31),
        period_end=PERIOD_END - timedelta(days=31),
    )
    return f"wamid.b{previous}s1"


async def prior_primary(session_maker, monkeypatch, code):
    message_id = await prior_message(session_maker, monkeypatch)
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
    await assert_report(session_maker, monkeypatch, ui_client, batch, sender, status, reason)


async def assert_report(session_maker, monkeypatch, ui_client, batch, sender, status, reason):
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


@pytest.mark.parametrize("code", [131000, 131026])
@pytest.mark.parametrize("promoted", [False, True], ids=["first-signed", "signed-repeat"])
@pytest.mark.parametrize("positive_first", [True, False], ids=["positive-first", "failure-first"])
@pytest.mark.parametrize(
    "kind,origin", [("delivered", "unsigned"), ("read", "foreign"), ("read", "expired"), ("delivered", "verified")]
)
async def test_signed_primary_failure_obeys_positive_provenance_in_either_order(
    session_maker, monkeypatch, ui_client, code, promoted, positive_first, kind, origin
):
    batch, carrier, sender = await authorize(session_maker)
    message = (
        await prior_primary(session_maker, monkeypatch, code)
        if promoted
        else await prior_message(session_maker, monkeypatch)
    )

    async def signed_failure():
        event = await enqueue(
            session_maker, monkeypatch, message, "failed", error_code=code, title="signed confirmation"
        )
        await _process(session_maker, CaptureProvider(), event)

    if not positive_first:
        await signed_failure()
    event = await enqueue(
        session_maker,
        monkeypatch,
        message,
        kind,
        signed=origin != "unsigned",
        recipient=person(2)["phone"] if origin in ("foreign", "expired") else None,
    )
    await _process(session_maker, CaptureProvider(), event)
    if origin == "expired":
        async with session_maker.begin() as db:
            await db.delete(await db.get(WhatsAppEvent, event))
    if positive_first:
        await signed_failure()

    stored = select(Failure.authenticity, Failure.match_state, Failure.evidence).where(
        Failure.provider_message_id == message
    )
    async with session_maker() as db:
        before = (await db.execute(stored)).one()
        assert before.authenticity == "signature_verified"
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    if origin in ("verified", "expired"):
        status, reason = "waiting", "followup_delivery_failure_uncertain"
    elif code == 131026:
        status, reason = "excluded", "followup_serious_delivery_failure"
    else:
        status, reason = "attempted", None
    await assert_report(session_maker, monkeypatch, ui_client, batch, sender, status, reason)
    async with session_maker() as db:
        assert (await db.execute(stored)).one() == before


async def test_signed_permanent_failure_remains_visible_when_its_counter_changes_during_check(
    session_maker, monkeypatch
):
    _, carrier, sender = await authorize(session_maker)
    message = await prior_message(session_maker, monkeypatch)
    failure = await enqueue(session_maker, monkeypatch, message, "failed", error_code=131026)
    await _process(session_maker, CaptureProvider(), failure)
    event = await enqueue(session_maker, monkeypatch, message, "delivered", signed=False)
    classify = scheduled_failures.verified_primary_failures

    async def finish_inbox_after_provenance_read(*args):
        nonlocal event
        result = await classify(*args)
        if event is not None:
            await _process(session_maker, CaptureProvider(), event)
            event = None
        return result

    monkeypatch.setattr(scheduled_failures, "verified_primary_failures", finish_inbox_after_provenance_read)
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert event is None and sender.count == 0
    if (await reports(session_maker))[0] == [("waiting", "followup_delivery_failure_uncertain")]:
        assert await scheduled_dispatch.run_due_once(
            session_maker, transports=carrier, now=lambda: NOW + timedelta(minutes=6)
        )
    assert (await reports(session_maker))[0] == [("excluded", "followup_serious_delivery_failure")]
    assert sender.count == 0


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


@pytest.mark.parametrize("retained", [True, False])
async def test_one_payload_budget_covers_the_whole_primary_failure_check(
    session_maker, monkeypatch, ui_client, retained
):
    """Two hundred and fifty six envelopes, and one check that reads each once.

    Proving that a delivered counter was stamped by an unrelated callback reads
    the envelope that stamped it, which is as much a full payload as any the
    journal lookup reads. Counted apart, the two reads together exceeded the
    budget and fetched the same envelope twice — and a retention between them
    discarded evidence this check had already read.
    """
    batch, carrier, sender = await authorize(session_maker)
    message_id = await prior_primary(session_maker, monkeypatch, 131026)
    # A signed delivery to somebody else stamped the counter of this message.
    delivery = await _receipt(
        session_maker, monkeypatch, "delivered", message=message_id, recipient=person(2)["phone"], version=900
    )
    for version in range(254):
        await _receipt(session_maker, monkeypatch, "sent", message=message_id, version=version)
    async with session_maker() as db:
        envelopes = await db.scalar(
            select(func.count())
            .select_from(WhatsAppEvent)
            .where(text(keys.SIGNED_PROCESSED), text("wa_status_id_keys_v1(payload) && ARRAY[md5(:id)]")),
            {"id": message_id},
        )
        assert envelopes == historical_primary_failures.MAX_HISTORICAL_FACTS

    loaded, payload_reads = [], []
    checked = historical_primary_failures.verified_primary_failures

    async def retire(db, event_id):
        # A raw delete, so this fixture's own cleanup is not one of the
        # payload reads being counted.
        async with db.begin() as session:
            await session.execute(delete(WhatsAppEvent).where(WhatsAppEvent.id == event_id))

    def record_load(obj, context):
        loaded.append(obj.id)

    def between_the_reads(connection, cursor, statement, params, context, many):
        # A payload read, not the compact identifier probe that checks whether
        # an envelope nothing is charged for is still retained.
        if "whatsapp_events.payload" in statement and "whatsapp_events.id IN" in statement:
            payload_reads.append(statement)
            if not retained and len(payload_reads) == 1:
                connection.connection.dbapi_connection.run_async(lambda driver: retire(session_maker, delivery))

    async def counted(*args):
        event.listen(WhatsAppEvent, "load", record_load)
        event.listen(Engine, "after_cursor_execute", between_the_reads)
        try:
            return await checked(*args)
        finally:
            event.remove(WhatsAppEvent, "load", record_load)
            event.remove(Engine, "after_cursor_execute", between_the_reads)

    monkeypatch.setattr(scheduled_failures, "verified_primary_failures", counted)
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    await assert_report(
        session_maker, monkeypatch, ui_client, batch, sender, "excluded", "followup_serious_delivery_failure"
    )
    assert 0 < len(loaded) <= historical_primary_failures.MAX_HISTORICAL_FACTS
    assert len(loaded) == len(set(loaded))
    assert len(payload_reads) == 1


@pytest.mark.parametrize(
    ("repeats", "kind"),
    [(255, "failed"), (256, "failed"), (255, "sent")],
    ids=["255_signed_repeats", "256_signed_repeats", "255_neutral_envelopes"],
)
async def test_the_read_budget_covers_the_proof_of_a_delivered_counter(
    session_maker, monkeypatch, ui_client, repeats, kind
):
    """An independently proven veto still needs one read, and must get it.

    A's permanent failure is signed in its own projection, so no journal read
    can add anything to it. What it does need is the envelope that stamped its
    delivered counter, and a single read settles that. B's unsigned transient
    failure is repeated by a journal deep enough to spend the whole budget, and
    allocated after that journal the one read the veto needed had nothing left
    to come from. The limit of 256 full envelopes holds, each is read once, and
    the proven veto excludes the recipient in every case.
    """
    veto, transient = await _two_earlier_vouchers(session_maker, "primary")
    # A's own failure is signed, and its delivered counter was stamped by a
    # signed delivery to somebody else: one envelope to read, and no more.
    await _receipt(session_maker, monkeypatch, "failed", message=veto, code=131026)
    stamp = await _receipt(
        session_maker, monkeypatch, "delivered", message=veto, recipient=person(2)["phone"], version=900
    )
    with monkeypatch.context() as old:
        _old_primary_inbox(old)
        await _receipt(session_maker, old, "failed", message=transient, signed=False, code=131000)
        # Its own envelope version, or the ingress would recognise the
        # unsigned copy of the same payload and keep that one instead.
        template = await _receipt(session_maker, old, kind, message=transient, code=131000, version=2)
        await _more_envelopes(session_maker, template, repeats - 1)
    async with session_maker() as db:
        envelopes = await db.scalar(
            select(func.count())
            .select_from(WhatsAppEvent)
            .where(text(keys.SIGNED_PROCESSED), text("wa_status_id_keys_v1(payload) && ARRAY[md5(:id)]")),
            {"id": transient},
        )
    assert envelopes == repeats

    reads = []
    checked = historical_primary_failures.verified_primary_failures

    async def counted(*args):
        loaded = []

        def record_load(obj, context):
            loaded.append(obj.id)

        event.listen(WhatsAppEvent, "load", record_load)
        try:
            return await checked(*args)
        finally:
            event.remove(WhatsAppEvent, "load", record_load)
            reads.append(loaded)

    monkeypatch.setattr(scheduled_failures, "verified_primary_failures", counted)
    await _next(session_maker, PERMANENT, ui_client, monkeypatch)
    assert reads
    for loaded in reads:
        assert stamp in loaded
        assert len(loaded) == len(set(loaded)) <= historical_primary_failures.MAX_HISTORICAL_FACTS


async def _stamp_and_mention(db, patch, *, stamped, mentioned, version):
    """One signed envelope: two counters set from somebody else's address, and a note.

    Both of the stamped message's counters come from this one callback, and it
    also mentions another message neutrally — so it belongs to that message's
    history as well. It is one payload either way, and one read.
    """
    foreign = person(2)["phone"]
    envelope = payload(stamped, "delivered", recipient=foreign)
    records = envelope["entry"][0]["changes"][0]["value"]["statuses"]
    for message, kind, recipient in ((stamped, "read", foreign), (mentioned, "sent", None)):
        records.append(payload(message, kind, recipient=recipient)["entry"][0]["changes"][0]["value"]["statuses"][0])
    for record in records:
        record["timestamp"] = str(int(NOW.timestamp()))
        record["pricing"] = {"envelope_version": version}
    reply = await _ingest(db, envelope, signed=True, monkeypatch=patch)
    assert reply.status_code == 200 and not reply.json()["ignored"]
    event_id = reply.json()["id"]
    await _process(db, CaptureProvider(), event_id)
    return event_id


def _counting_check(monkeypatch, reads):
    checked = historical_primary_failures.verified_primary_failures

    async def counted(*args):
        loaded = []

        def record_load(obj, context):
            loaded.append(obj.id)

        event.listen(WhatsAppEvent, "load", record_load)
        try:
            return await checked(*args)
        finally:
            event.remove(WhatsAppEvent, "load", record_load)
            reads.append(loaded)

    monkeypatch.setattr(scheduled_failures, "verified_primary_failures", counted)


async def _signed_history(sessions, message):
    async with sessions() as db:
        return await db.scalar(
            select(func.count())
            .select_from(WhatsAppEvent)
            .where(text(keys.SIGNED_PROCESSED), text("wa_status_id_keys_v1(payload) && ARRAY[md5(:id)]")),
            {"id": message},
        )


@pytest.mark.parametrize(
    ("history", "code", "expected"),
    [
        (255, 131000, SENT),
        (256, 131000, SENT),
        (257, 131000, UNCERTAIN),
        (255, 131026, PERMANENT),
        (256, 131026, PERMANENT),
        (257, 131026, PERMANENT),
    ],
    ids=["255_transient", "256_transient", "257_transient", "255_permanent", "256_permanent", "257_permanent"],
)
async def test_the_budget_is_allocated_over_the_unique_events_a_decision_needs(
    session_maker, monkeypatch, ui_client, history, code, expected
):
    """Two hundred and fifty six reads, counted over DISTINCT envelopes.

    A's failure is signed in its own projection and both of its counters were
    stamped by one signed callback to another address, which a single read
    settles; that same envelope mentions B neutrally, so it is also one of the
    envelopes in B's history. Reserving the read and then charging its
    identifier to the journal as well counted it twice, and a history that
    exactly filled the limit became unreadable because one of its own envelopes
    had already been fetched — leaving a fully explained transient failure
    waiting on nothing. One envelope too many still waits.
    """
    budget = historical_primary_failures.MAX_HISTORICAL_FACTS
    veto, quiet = await _two_earlier_vouchers(session_maker, "primary")
    await _receipt(session_maker, monkeypatch, "failed", message=veto, code=code)
    stamp = await _stamp_and_mention(session_maker, monkeypatch, stamped=veto, mentioned=quiet, version=900)
    with monkeypatch.context() as old:
        _old_primary_inbox(old)
        await _receipt(session_maker, old, "failed", message=quiet, signed=False, code=131000)
        neutral = await _receipt(session_maker, old, "sent", message=quiet, version=2)
        await _more_envelopes(session_maker, neutral, history - 2)
    assert await _signed_history(session_maker, quiet) == history

    reads = []
    _counting_check(monkeypatch, reads)
    await _next(session_maker, expected, ui_client, monkeypatch)
    assert reads
    for loaded in reads:
        # The proof of a counter and the history that shares that envelope are
        # the same payload, read once and charged once.
        assert stamp in loaded
        assert len(loaded) == len(set(loaded)) <= budget


@pytest.mark.parametrize(("history", "expected"), [(256, PERMANENT), (257, UNCERTAIN)], ids=["fits", "one_over"])
async def test_an_unsigned_failure_pays_for_its_repeat_and_for_its_counter_source(
    session_maker, monkeypatch, ui_client, history, expected
):
    """An old unsigned failure needs two different envelopes, and both are charged.

    Its signed repeat comes from the journal, and the unverified callback that
    stamped its delivered counter is not in that journal at all — so proving
    what the counter was costs a read of its own. Those two are what the
    decision needs, and they are what it is charged: the rest of this history
    is signed envelopes that report nothing but `sent` on this message, which
    belong to its SIZE and can answer none of its questions. Charging them as
    well spent the budget on payloads with no answer in them, and a history
    that exactly filled the limit then had nothing left for the one read its
    own counter proof needed. The position waits when the history itself can no
    longer be enumerated within the budget.
    """
    budget = historical_primary_failures.MAX_HISTORICAL_FACTS
    batch, carrier, sender = await authorize(session_maker)
    message_id = await prior_primary(session_maker, monkeypatch, 131026)
    # An unverified delivery stamped the counter. It is not a signed journal
    # envelope, and reading it is what tells this check it was not a receipt.
    await _receipt(session_maker, monkeypatch, "delivered", message=message_id, signed=False, version=800)
    with monkeypatch.context() as old:
        _old_primary_inbox(old)
        neutral = await _receipt(session_maker, old, "sent", message=message_id, version=2)
        await _more_envelopes(session_maker, neutral, history - 2)
    assert await _signed_history(session_maker, message_id) == history

    reads = []
    _counting_check(monkeypatch, reads)
    assert await scheduled_dispatch.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    await assert_report(session_maker, monkeypatch, ui_client, batch, sender, *expected)
    assert reads
    for loaded in reads:
        assert len(loaded) == len(set(loaded)) <= budget
    # The signed repeat and the envelope that stamped the counter. No more.
    assert max(len(loaded) for loaded in reads) == (2 if expected == PERMANENT else 0)
