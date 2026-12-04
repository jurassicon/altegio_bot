"""Resolve callback signatures lost to older workers' first-write-wins fact keys."""

from collections import Counter, defaultdict
from collections.abc import Callable, Collection
from dataclasses import dataclass, field
from datetime import datetime
from typing import NamedTuple

from sqlalchemy import Integer, Select, Text, case, cast, func, literal, or_, select, text, true
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, array
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from altegio_bot.campaigns.easyweek_voucher_production.delivery_evidence import (
    DELIVERED_SOURCE_EVENT,
    READ_SOURCE_EVENT,
)
from altegio_bot.models import whatsapp_status_keys_v1 as keys
from altegio_bot.models.models import (
    DELIVERY_FAILURE_MATCH_CONFIRMED,
    DELIVERY_FAILURE_MATCH_UNPROVEN,
    DELIVERY_FAILURE_SOURCE_CALLBACK,
    DELIVERY_RECEIPT_MATCH_CONFIRMED,
    FOLLOWUP_CALLBACK_FAILED,
    INBOUND_AUTHENTICITY_SIGNED,
    INBOUND_AUTHENTICITY_UNVERIFIED,
    WhatsAppEvent,
)
from altegio_bot.models.models import (
    EasyWeekVoucherFollowupCallback as Callback,
)
from altegio_bot.models.models import (
    EasyWeekVoucherProductionDeliveryFailure as Failure,
)
from altegio_bot.models.models import (
    EasyWeekVoucherProductionDeliveryReceipt as Positive,
)
from altegio_bot.services.meta_error_classifier import DELIVERY_PERMANENT_ERROR_CODES, parse_meta_error_code
from altegio_bot.webhooks.whatsapp_statuses import HANDLED_STATUSES, extract_statuses
from altegio_bot.whatsapp_consent import is_chatwoot_sourced, recipient_route_digest, sender_route_digest

MAX_HISTORICAL_FACTS = 256
UNKNOWN = (DELIVERY_FAILURE_MATCH_UNPROVEN, False, None)


class Receipt(NamedTuple):
    message_id: str
    kind: str
    code: int | None
    sender: str | None
    recipient: str | None
    event_at: datetime | None


def receipt_columns(table):
    kind = literal(FOLLOWUP_CALLBACK_FAILED) if table is Failure else table.kind
    return (
        table.provider_message_id,
        kind,
        table.meta_error_code,
        table.observed_sender_digest,
        table.observed_recipient_digest,
        table.event_at,
    )


@dataclass
class Repeats:
    exact: set[Receipt] = field(default_factory=set)
    uncertain: set[Receipt] = field(default_factory=set)
    incomplete_messages: set[str] = field(default_factory=set)


@dataclass
class Payloads:
    """One budget of full inbox envelopes for a whole check, each read once.

    The journal lookup is not the only place a check reads a payload: proving
    that a delivered or read counter was stamped by an unrelated callback reads
    the envelope that stamped it. Counting those separately let one check
    transfer more than a budget, and read the very same envelope twice. The
    cache answers the second question from the first answer, and the budget
    spans the call.
    """

    events: dict[int, WhatsAppEvent] = field(default_factory=dict)
    read_ids: set[int] = field(default_factory=set)
    exhausted: bool = False

    async def load(self, session: AsyncSession, ids: Collection[int]) -> bool:
        wanted = sorted(set(ids) - self.read_ids)
        if not wanted:
            return True
        if len(wanted) > MAX_HISTORICAL_FACTS - len(self.read_ids):
            self.exhausted = True
            return False
        rows = await session.scalars(select(WhatsAppEvent).where(WhatsAppEvent.id.in_(wanted)))
        self.events.update({event.id: event for event in rows})
        self.read_ids.update(wanted)
        return True

    def signed(self, event_id: int) -> WhatsAppEvent | None:
        """The journal's own admission rule, re-applied to a cached envelope.

        Retention or a demoted signature between the two reads is exactly what
        this catches, which is why the rule is applied again and not assumed.
        """
        event = self.events.get(event_id)
        if event is None or event.status != "processed":
            return None
        if event.inbound_authenticity != INBOUND_AUTHENTICITY_SIGNED:
            return None
        return event


def _candidate_messages(message_ids: set[str]):
    return select(func.unnest(cast(sorted(message_ids), ARRAY(Text))).label("message_id")).subquery()


def _json_array(value: ColumnElement) -> ColumnElement:
    """The value itself when it is a JSON array, and an empty array otherwise."""
    return case((func.jsonb_typeof(value) == "array", value), else_=cast(literal("[]"), JSONB))


def _status_rows():
    """The statuses of this envelope, expanded as the handler expands them.

    Returns the FROM clause, the status entry and the change that carried it.

    :func:`extract_statuses` walks three JSON arrays and ignores anything that
    is not one. ``jsonb_path_query`` in its default lax mode does the opposite:
    ``statuses[*]`` wraps a bare object into a one-element array, so SQL read a
    status the handler never parses. One signed envelope carrying a proper
    array for one message and a bare object for another then counted for both
    here and for only one of them there, and a few hundred such envelopes could
    bury a decision on evidence the handler never saw.
    """
    entries = (
        func.jsonb_array_elements(_json_array(WhatsAppEvent.payload.op("->")("entry")))
        .table_valued("entry")
        .render_derived()
    )
    changes = (
        func.jsonb_array_elements(_json_array(entries.c.entry.op("->")("changes")))
        .table_valued("change")
        .render_derived()
        .lateral()
    )
    statuses = (
        func.jsonb_array_elements(_json_array(changes.c.change.op("->")("value").op("->")("statuses")))
        .table_valued("st")
        .render_derived()
        .lateral()
    )
    return entries.join(changes, true()).join(statuses, true()), statuses.c.st, changes.c.change


def _names(entry: ColumnElement, message: ColumnElement) -> ColumnElement:
    return func.btrim(entry.op("->>")("id"), keys.WHITESPACE) == message


def _normalised(entry: ColumnElement) -> ColumnElement:
    return func.btrim(func.lower(entry.op("->>")("status")), keys.WHITESPACE)


def _reports(message: ColumnElement, statuses: Collection[str], *outer) -> ColumnElement:
    """Does this envelope report one of these statuses for EXACTLY this message?

    ``wa_status_id_keys_v1`` keys every status identifier a payload carries,
    whatever status stood beside it and whichever message the rest of the
    envelope was about. It is an index prefilter and nothing else. How large a
    message's own history is, and whether a stored envelope could speak for its
    failure, are both decided on the handler's normalisation of that exact
    entry: trimmed, lowercased, and in the handler's own handled set. Counted
    by the key alone, envelopes carrying a status the handler never processes
    for one message and a delivery for another made the first message's history
    look unreadable, and a signed ``sent`` passed for proof of a failure.
    """
    rows, st, _ = _status_rows()
    return (
        select(literal(1))
        .select_from(rows)
        .where(
            func.jsonb_typeof(st.op("->")("id")) == "string",
            _names(st, message),
            _normalised(st).in_(sorted(statuses)),
        )
        .correlate(WhatsAppEvent, *outer)
        .exists()
    )


async def _probe_histories(
    session: AsyncSession, message_ids: set[str], matching: Callable[[ColumnElement, object], Select]
) -> set[str]:
    """Name every message whose OWN history can be read within the budget.

    One compact statement, and one bounded probe per candidate inside it: each
    skips at most a budget of index rows and transfers nothing. Asking instead
    whether a history fits an equal SHARE of the budget made the answer depend
    on how many other messages happened to share the lookup, and granting one
    extra full probe to a guessed favourite made it depend on their identifiers.
    Which of the readable histories are then loaded is a budget question, and
    :func:`_within_budget` answers it.
    """
    if not 1 < len(message_ids) <= MAX_HISTORICAL_FACTS:
        return set()
    candidates = _candidate_messages(message_ids)
    message = candidates.c.message_id
    overflow = matching(message, candidates).correlate(candidates).offset(MAX_HISTORICAL_FACTS).limit(1).exists()
    return set(await session.scalars(select(message).where(~overflow)))


def _permanent_identities(facts) -> dict[str, set[tuple[str | None, str | None, int | None]]]:
    """Per message, the identity of every stored fact that claims a permanent code."""
    wanted: dict[str, set[tuple[str | None, str | None, int | None]]] = defaultdict(set)
    for message, sender, recipient, code in facts:
        if code in DELIVERY_PERMANENT_ERROR_CODES:
            wanted[message].add((sender, recipient, code))
    return wanted


async def _provable_failures(session: AsyncSession, wanted: dict) -> set[str]:
    """Which of these permanent facts a retained signed envelope could confirm.

    A permanent code in a stored projection is only a hint: nothing is proven
    without a signed envelope that reports a FAILURE for that exact message,
    with that code, on that message's own route. A signed ``sent`` or
    ``delivered`` — on this message or on another one that shares the envelope —
    proves no failure at all, and a failure Meta reported for somebody else's
    address can never account for this one. The final verdict compares message,
    route, code and time; a preference that asked only whether SOME failure was
    reported for the identifier handed the budget to whichever identifier
    sorted first instead.

    Only each signed failure's route and code cross the boundary, never a
    payload, and the digests are computed here by the same functions that wrote
    the stored ones.
    """
    if not wanted:
        return set()
    candidates = _candidate_messages(set(wanted))
    message = candidates.c.message_id
    rows, st, change = _status_rows()
    metadata = change.op("->")("value").op("->")("metadata")
    errors = st.op("->")("errors")
    first = case((func.jsonb_typeof(errors) == "array", errors.op("->")(cast(literal(0), Integer))))
    keyed = func.wa_status_id_keys_v1(WhatsAppEvent.payload).op("&&")(array([func.md5(message)]))
    query = (
        select(
            message,
            case(
                (
                    func.jsonb_typeof(metadata.op("->")("phone_number_id")) == "string",
                    metadata.op("->>")("phone_number_id"),
                )
            ),
            st.op("->>")("recipient_id"),
            first.op("->>")("code"),
        )
        .select_from(candidates.join(WhatsAppEvent, keyed).join(rows, true()))
        .where(
            text(keys.SIGNED_PROCESSED),
            func.jsonb_typeof(st.op("->")("id")) == "string",
            _names(st, message),
            _normalised(st) == FOLLOWUP_CALLBACK_FAILED,
        )
        .distinct()
        .limit(MAX_HISTORICAL_FACTS + 1)
    )
    found = (await session.execute(query)).all()
    if len(found) > MAX_HISTORICAL_FACTS:
        # More distinct routes and codes than the whole budget. Nothing is
        # preferred rather than an arbitrary prefix of them.
        return set()
    provable = set()
    for candidate, phone_number_id, recipient, code in found:
        identity = (
            sender_route_digest(phone_number_id),
            recipient_route_digest(recipient),
            parse_meta_error_code(code),
        )
        if identity in wanted.get(candidate, ()):
            provable.add(candidate)
    return provable


def _within_budget(
    costs: dict[str, set[int]], preferred: set[str], budget: int | None = None, used: Collection[int] = ()
) -> set[str]:
    """Select whole histories. Shared envelopes cost one payload across all messages.

    ``budget`` is the WHOLE limit and ``used`` the identifiers it has already
    been spent on, so an envelope this check has read once is free to every
    history that shares it. Subtracting those reads from the budget while still
    charging their identifiers counted the same envelope twice, and a history
    that exactly filled the limit became unreadable because one of its own
    envelopes had already been fetched.
    """
    budget = MAX_HISTORICAL_FACTS if budget is None else budget
    selected, used = set(), set(used)
    for message in sorted(costs, key=lambda m: (m not in preferred, len(costs[m]), m)):
        required = costs[message] - used
        if len(required) <= budget - len(used):
            selected.add(message)
            used.update(required)
    return selected


async def _preferred_messages(session: AsyncSession, sample: list, *, probe_evidence: bool) -> set[str]:
    wanted = _permanent_identities((m, sender, recipient, code) for m, _, code, sender, recipient in sample)
    hinted = set(wanted)
    if not probe_evidence or len(hinted) < 2:
        return hinted
    # Several histories claim a permanent failure and the budget cannot hold
    # them all. Only one a signed envelope could confirm could change the
    # decision, so that is the one worth reading.
    return await _provable_failures(session, wanted) or hinted


async def _projection_rows(session: AsyncSession, query: Select, table, sources: Select) -> tuple[list, bool]:
    # Only compact identifiers and a hint about potential vetoes are sampled:
    # which route and code each candidate fact claims is what decides whether a
    # signed envelope could confirm it at all.
    # Fetch full projections once, across all selected messages together.
    message = table.provider_message_id
    probe = query.with_only_columns(
        message,
        table.id,
        table.meta_error_code,
        table.observed_sender_digest,
        table.observed_recipient_digest,
        maintain_column_froms=True,
    )
    # The budget is the threshold, not twice it. Above it the transfer already
    # cannot hold every history, so which of them is worth reading has to be
    # decided on evidence; waiting for twice the budget left the 257-to-512 row
    # range choosing by identifier order, where a decoy carrying the same
    # permanent code and no signed envelope at all could win.
    sample = (await session.execute(probe.limit(MAX_HISTORICAL_FACTS + 1))).all()
    if not sample:
        return [], True
    large = len(sample) > MAX_HISTORICAL_FACTS
    if large:
        candidates = sources.limit(MAX_HISTORICAL_FACTS + 1).subquery()
        has_facts = probe.where(message == candidates.c.message_id).correlate(candidates).exists()
        ids = set(await session.scalars(select(candidates.c.message_id).where(has_facts)))
        readable = await _probe_histories(session, ids, lambda m, _: probe.where(message == m))
        # Each readable history is sampled on its own, bounded by the budget.
        # One shared sample of all of them is truncated at its own bound as
        # soon as two of them are large, and a truncated sample can cost
        # nobody: three histories of 171 each left it with no facts at all
        # rather than with the one history it could have read in full.
        sample = []
        for candidate in sorted(readable):
            own = (await session.execute(probe.where(message == candidate).limit(MAX_HISTORICAL_FACTS + 1))).all()
            if len(own) <= MAX_HISTORICAL_FACTS:
                sample.extend(own)
        if not sample:
            return [], False
    costs = defaultdict(set)
    for row in sample:
        costs[row[0]].add(row[1])
    preferred = await _preferred_messages(session, sample, probe_evidence=large)
    selected = _within_budget(costs, preferred)
    if not selected:
        return [], False
    complete = not large and selected == costs.keys()
    # Load exactly the rows this sample selected, by identifier. Under READ
    # COMMITTED another transaction can add a projection between the two
    # reads, and re-reading the predicate let that unrelated row push the
    # transfer over the budget and discard a history which was independently
    # provable when it was sampled. Nothing beyond the selection is fetched,
    # so no extra full row is read to discover an overflow either.
    chosen = sorted(set().union(*(costs[m] for m in selected)))
    rows = (await session.execute(query.where(table.id.in_(chosen)))).all()
    return list(rows), complete


# Returns, for each signed event, the message IDs of this lookup it carries.
# Which messages an event accounts for has to be known BEFORE its payload is
# read: under READ COMMITTED the envelope can be retained away between the two
# reads, and then only the messages that event spoke for become unprovable.
# Treating the whole lookup as unprovable discarded evidence that was still
# there, and the message whose own proof vanished is the one that must wait.
# ``:own`` bounds the rows to the history being read, while ``:ids`` keeps the
# aggregation over every message of the lookup: a shared envelope read for one
# history still has to name the others it reports on, or a second message it
# spoke for can neither charge it nor notice that it was retained away before
# its own turn came.
# Entries are expanded as :func:`extract_statuses` expands them and a status is
# normalised exactly as the webhook handler normalises it, with the handler's
# own handled set: the two must agree about which envelope proves what, or the
# same bytes decide differently depending on who read them.
_SIGNED_HITS = f"""
    SELECT id, owners.messages, owners.relevant
    FROM whatsapp_events
    CROSS JOIN LATERAL (
        SELECT array_agg(DISTINCT message_id) FILTER (WHERE kind = ANY(:handled)) AS messages,
               array_agg(DISTINCT message_id) FILTER (
                   WHERE kind = ANY(:handled) AND kind IS DISTINCT FROM 'sent'
               ) AS relevant
        FROM (
            SELECT btrim(st->>'id', :whitespace) AS message_id,
                   btrim(lower(st->>'status'), :whitespace) AS kind
            FROM jsonb_array_elements(
                     CASE WHEN jsonb_typeof(payload->'entry') = 'array'
                          THEN payload->'entry' ELSE '[]'::jsonb END) AS e
            CROSS JOIN LATERAL jsonb_array_elements(
                     CASE WHEN jsonb_typeof(e->'changes') = 'array'
                          THEN e->'changes' ELSE '[]'::jsonb END) AS c
            CROSS JOIN LATERAL jsonb_array_elements(
                     CASE WHEN jsonb_typeof(c->'value'->'statuses') = 'array'
                          THEN c->'value'->'statuses' ELSE '[]'::jsonb END) AS st
            WHERE jsonb_typeof(st->'id') = 'string'
        ) AS statuses
        WHERE message_id = ANY(CAST(:ids AS text[]))
    ) AS owners
    WHERE {keys.SIGNED_PROCESSED} AND wa_status_id_keys_v1(payload) &&
          ARRAY(SELECT md5(m) FROM unnest(CAST(:own AS text[])) AS m)
          AND owners.messages && CAST(:own AS text[])
    LIMIT :limit
"""


class Hit(NamedTuple):
    """One compact journal row: an envelope, and the messages it reports on."""

    id: int
    messages: tuple[str, ...]
    relevant: tuple[str, ...]


async def _signed_repeats(session: AsyncSession, facts: Collection[Receipt], payloads: Payloads) -> Repeats:
    """A missing time can hold admission, but cannot prove an otherwise different fact."""
    result = Repeats()
    if not facts:
        return result
    by_identity = defaultdict(set)
    for fact in facts:
        by_identity[fact[:-1]].add(fact)
    message_ids = {f.message_id for f in facts}
    signed = select(WhatsAppEvent.id).where(text(keys.SIGNED_PROCESSED))
    message_keys = func.wa_status_id_keys_v1(WhatsAppEvent.payload)
    limit = 2 * MAX_HISTORICAL_FACTS + 1
    binds = {"whitespace": keys.WHITESPACE, "handled": sorted(HANDLED_STATUSES)}
    hits = text(_SIGNED_HITS).bindparams(limit=limit, **binds)
    everything = sorted(message_ids)
    found = (await session.execute(hits, {"ids": everything, "own": everything})).all()
    if len(found) == limit:
        readable = await _probe_histories(
            session,
            message_ids,
            lambda m, candidates: signed.where(
                message_keys.op("&&")(array([func.md5(m)])), _reports(m, HANDLED_STATUSES, candidates)
            ),
        )
        result.incomplete_messages = message_ids - readable
        if not readable:
            return result
        sampled = defaultdict(set)
        for row in found:
            for message in set(row.messages) & readable:
                sampled[message].add(row.id)
        # Each readable history is re-read ON ITS OWN, bounded by the budget.
        # One shared statement is truncated at exactly the bound that truncated
        # it the first time, so three histories of 171 envelopes each lost all
        # three instead of keeping the one that carried the proof. Merging the
        # per-history rows back together keeps an envelope shared by several
        # messages one payload, which is what its cost has to be.
        own = text(_SIGNED_HITS).bindparams(limit=MAX_HISTORICAL_FACTS + 1, **binds)
        order = sorted(readable)
        merged: dict[int, tuple[set[str], set[str]]] = {}
        seen: dict[str, set[int]] = {}
        claimed = defaultdict(set)
        for message in order:
            history = (await session.execute(own, {"ids": order, "own": [message]})).all()
            if len(history) > MAX_HISTORICAL_FACTS:
                result.incomplete_messages.add(message)
                continue
            seen[message] = {row.id for row in history}
            for row in history:
                owners, relevant = merged.setdefault(row.id, (set(), set()))
                reported = set(row.messages or ()) & readable
                owners.update(reported)
                relevant.update(set(row.relevant or ()) & readable)
                for owner in reported:
                    claimed[owner].add(row.id)
        for message in order:
            # An envelope sampled a moment ago, or seen while another history
            # was being read, can be retained away before this one's own turn.
            # Only the messages it spoke for lose that evidence.
            if message in seen and (sampled[message] | claimed[message]) - seen[message]:
                result.incomplete_messages.add(message)
        found = [
            Hit(event_id, tuple(sorted(owners)), tuple(sorted(relevant)))
            for event_id, (owners, relevant) in sorted(merged.items())
        ]

    wanted = _permanent_identities((f.message_id, f.sender, f.recipient, f.code) for f in facts)
    preferred = set(wanted)
    if len(preferred) > 1:
        # The same evidence question the projection lookup asks. A hundred and
        # twenty nine signed deliveries on one identifier and as many signed
        # confirmations of the failure on another both claim a permanent code
        # and together overflow the budget, and only the second could confirm
        # anything. Preferring every hinted identifier equally left that tie to
        # whichever of them sorted first.
        preferred = await _provable_failures(session, wanted) or preferred
    costs = defaultdict(set)
    counts = Counter()
    compact = len(found) > MAX_HISTORICAL_FACTS
    for row in found:
        relevant = set(row.relevant or ())
        for message in row.messages:
            counts[message] += 1
            needed = costs[message]
            # An envelope can contain a neutral status on this message and a
            # delivery on a different one. Only charge it where proof needs it.
            if not compact or message in relevant:
                needed.add(row.id)
    result.incomplete_messages.update(m for m, n in counts.items() if n > MAX_HISTORICAL_FACTS)
    readable_costs = {m: ids for m, ids in costs.items() if m not in result.incomplete_messages}
    # The whole budget, minus the envelopes it has already been spent on: an
    # envelope read to prove what stamped a counter is the same envelope here,
    # and charging it a second time cost a history that exactly fitted.
    selected = _within_budget(readable_costs, preferred, MAX_HISTORICAL_FACTS, payloads.read_ids)
    result.incomplete_messages.update(readable_costs.keys() - selected)
    event_ids = set().union(*(costs[m] for m in selected))
    batch = [row for row in found if row.id in event_ids]
    if compact:
        neutral = {row.id: set(row.messages) & selected for row in found if row.id not in event_ids}
        if neutral:
            retained = set(await session.scalars(signed.where(WhatsAppEvent.id.in_(neutral))))
            for missing in neutral.keys() - retained:
                result.incomplete_messages.update(neutral[missing])
    await _apply_signed_batch(session, batch, by_identity, result, payloads)
    return result


async def _apply_signed_batch(
    session: AsyncSession, batch: list, by_identity: dict, result: Repeats, payloads: Payloads
) -> None:
    """Read and classify one bounded batch of retained payloads."""
    if not batch:
        return
    accounted = {row.id: set(row.messages) for row in batch}
    # The whole check shares one budget of payloads, and reads each at most
    # once. Reapply authenticity and detect retention between the two reads.
    if not await payloads.load(session, accounted):
        result.incomplete_messages.update(*accounted.values())
        return
    events = [event for event_id in accounted if (event := payloads.signed(event_id)) is not None]
    for event_id in accounted.keys() - {event.id for event in events}:
        result.incomplete_messages |= accounted[event_id]
    for event in events:
        if is_chatwoot_sourced(event, event.payload):
            continue
        for status in extract_statuses(event.payload, observed_at=event.received_at):
            if status["provider_message_id"] in result.incomplete_messages:
                continue
            receipt = Receipt(
                status["provider_message_id"],
                status["status"],
                parse_meta_error_code(status["error_code"]) if status["status"] == FOLLOWUP_CALLBACK_FAILED else None,
                sender_route_digest(status["phone_number_id"]),
                recipient_route_digest(status["recipient_id"]),
                status["event_at"],
            )
            for candidate in by_identity.get(receipt[:-1], ()):
                if receipt.event_at is not None and receipt.event_at == candidate.event_at:
                    result.exact.add(candidate)
                elif receipt.event_at is None or candidate.event_at is None:
                    # Older workers validated against processing time, not receipt time.
                    # A different plausible instant remains a distinct fact.
                    result.uncertain.add(candidate)


def primary_success_columns(item, attempt):
    # A later genuine receipt can arrive after an unrelated callback already
    # stamped the counter. Its proof survives inbox retention.
    proven = (
        select(1)
        .where(
            Positive.match_state == DELIVERY_RECEIPT_MATCH_CONFIRMED,
            Positive.authenticity == INBOUND_AUTHENTICITY_SIGNED,
            Positive.route_proven.is_(True),
            Positive.item_id == item.id,
            Positive.batch_id == item.batch_id,
            Positive.slot == item.slot,
            or_(Positive.attempt_id.is_(None), Positive.attempt_id == attempt.id),
            Positive.provider_message_id == item.provider_message_id,
            Positive.observed_sender_digest == attempt.sender_phone_number_id_digest,
            Positive.observed_recipient_digest == attempt.recipient_digest,
        )
        .correlate(item, attempt)
        .exists()
    )
    return (
        proven,
        item.delivered_at,
        item.evidence[DELIVERED_SOURCE_EVENT],
        item.read_at,
        item.evidence[READ_SOURCE_EVENT],
    )


def _unrelated_positive(event: WhatsAppEvent | None, kind: str, fact: Receipt) -> bool:
    """Only discard a counter when its actual callback explains it completely."""
    if event is None or is_chatwoot_sourced(event, event.payload):
        return False
    found = False
    for status in extract_statuses(event.payload, observed_at=event.received_at):
        if status["provider_message_id"] != fact.message_id or status["status"] not in ("delivered", "read"):
            continue
        if kind == "read" and status["status"] != "read":
            continue
        found = True
        if event.inbound_authenticity == INBOUND_AUTHENTICITY_UNVERIFIED:
            continue
        sender = sender_route_digest(status["phone_number_id"])
        recipient = recipient_route_digest(status["recipient_id"])
        if sender in (None, fact.sender) and recipient in (None, fact.recipient):
            return False
    return found


class PrimaryEvidence(NamedTuple):
    route_proven: bool
    has_confirmed_receipt: bool
    delivered_at: datetime | None
    delivered_source: object
    read_at: datetime | None
    read_source: object

    def marked_sources(self):
        # An old, malformed or absent source link cannot explain the counter.
        for kind, stamp, source in (
            ("delivered", self.delivered_at, self.delivered_source),
            ("read", self.read_at, self.read_source),
        ):
            if stamp is not None:
                yield kind, source if type(source) is int and 0 < source < 2**63 else None

    def failure_is_confirmed(self, receipt: Receipt, events: dict[int, WhatsAppEvent]) -> bool:
        return (
            self.route_proven
            and not self.has_confirmed_receipt
            and all(
                source is not None and _unrelated_positive(events.get(source), kind, receipt)
                for kind, source in self.marked_sources()
            )
        )


def _counter_sources(rows: dict, receipts: Collection[Receipt]) -> set[int]:
    """The envelopes that have to be read to interpret these failures' counters."""
    return {source for receipt in receipts for _, source in rows[receipt][2].marked_sources() if source is not None}


async def verified_primary_failures(
    session: AsyncSession, query: Select, sources: Select
) -> tuple[set[tuple[str, bool, int | None]], set[int]]:
    payloads = Payloads()
    facts, complete = await _projection_rows(session, query, Failure, sources)
    rows = {
        Receipt(*fields): (
            fact_id,
            signed,
            PrimaryEvidence(route, proven, delivered_at, delivery_source, read_at, read_source),
        )
        for *fields, fact_id, signed, route, proven, delivered_at, delivery_source, read_at, read_source in facts
    }
    proven = {receipt for receipt, (_, signed, _) in rows.items() if signed}
    signed_ids = {rows[receipt][0] for receipt in proven}
    # A failure the projection already carries signed needs no journal read at
    # all. The only payload it spends is the proof of what stamped its
    # delivered or read counter, which is as much a full envelope as any the
    # journal reads — so it is charged to the budget FIRST. Allocated the other
    # way round, 256 signed repeats of a temporary error on another message
    # left no read at all for a veto that was already independently proven.
    await payloads.load(session, _counter_sources(rows, proven))
    repeats = await _signed_repeats(session, [r for r, (_, signed, _) in rows.items() if not signed], payloads)
    repeats.exact |= proven
    # The same budget, and the same envelopes: one this check already read is
    # answered from the cache rather than fetched again.
    await payloads.load(session, _counter_sources(rows, repeats.exact))
    verified = set()
    for receipt in repeats.exact:
        evidence = rows[receipt][2]
        confirmed = evidence.failure_is_confirmed(receipt, payloads.events)
        state = DELIVERY_FAILURE_MATCH_CONFIRMED if confirmed else DELIVERY_FAILURE_MATCH_UNPROVEN
        verified.add((state, evidence.route_proven, receipt.code))
    if not complete or repeats.incomplete_messages or repeats.uncertain or payloads.exhausted:
        verified.add(UNKNOWN)
    return verified, signed_ids


class CallbackHistory(NamedTuple):
    exact: set[int]
    ambiguous: set[int]
    incomplete: bool
    complete_messages: set[str]


async def historical_callback_ids(session: AsyncSession, unverified: Select, sources: Select) -> CallbackHistory:
    rows, complete = await _projection_rows(session, unverified, Callback, sources)
    by_receipt = {Receipt(*fields): fact_id for *fields, fact_id in rows}
    repeats = await _signed_repeats(session, by_receipt.keys(), Payloads())
    return CallbackHistory(
        {by_receipt[r] for r in repeats.exact},
        {by_receipt[r] for r in repeats.uncertain},
        not complete or bool(repeats.incomplete_messages),
        {r.message_id for r in by_receipt} - repeats.incomplete_messages,
    )


async def retained_failure_ids(
    session: AsyncSession, *, primary_ids: set[str], followup_ids: set[str], sender_digest: str, recipient_digest: str
) -> set[str] | None:
    """For already route-scoped pending positives, find a retained signed failure on their exact route."""
    if not (primary_ids or followup_ids):
        return set()

    def scoped(table, ids):
        return select(*receipt_columns(table), table.authenticity).where(
            table.provider_message_id.in_(ids),
            table.authenticity.in_((INBOUND_AUTHENTICITY_SIGNED, INBOUND_AUTHENTICITY_UNVERIFIED)),
            table.observed_sender_digest == sender_digest,
            table.observed_recipient_digest == recipient_digest,
        )

    query = (
        scoped(Failure, primary_ids)
        .where(Failure.source == DELIVERY_FAILURE_SOURCE_CALLBACK, Failure.attempt_id.is_not(None))
        .union_all(
            scoped(Callback, followup_ids).where(
                Callback.kind == FOLLOWUP_CALLBACK_FAILED, Callback.send_id.is_not(None)
            )
        )
        .limit(MAX_HISTORICAL_FACTS + 1)
    )
    rows = (await session.execute(query)).all()
    if len(rows) > MAX_HISTORICAL_FACTS:
        return None
    # A repair may have promoted a legacy row since the queued-status lookup.
    # Keep that newer proof even if its processed envelope has since expired.
    verified = {row[0] for row in rows if row[-1] == INBOUND_AUTHENTICITY_SIGNED}
    unverified = [Receipt(*row[:-1]) for row in rows if row[-1] == INBOUND_AUTHENTICITY_UNVERIFIED]
    repeats = await _signed_repeats(session, unverified, Payloads())
    if repeats.incomplete_messages:
        return None
    return verified | {r.message_id for r in repeats.exact | repeats.uncertain}
