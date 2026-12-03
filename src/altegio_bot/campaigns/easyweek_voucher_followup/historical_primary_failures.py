"""Resolve callback signatures lost to older workers' first-write-wins fact keys."""

from collections import Counter, defaultdict
from collections.abc import Callable, Collection
from dataclasses import dataclass, field
from datetime import datetime
from typing import NamedTuple

from sqlalchemy import Select, Text, cast, func, literal, or_, select, text
from sqlalchemy.dialects.postgresql import ARRAY, array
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
from altegio_bot.webhooks.whatsapp_statuses import extract_statuses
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


async def _probe_histories(
    session: AsyncSession,
    message_ids: set[str],
    matching: Callable[[ColumnElement], Select],
    preferred: set[str],
    sampled: Collection[str],
) -> set[str]:
    """Bound index work on large overflows, independently of the number of messages."""
    if not 1 < len(message_ids) <= MAX_HISTORICAL_FACTS:
        return set()
    candidates = select(func.unnest(cast(sorted(message_ids), ARRAY(Text))).label("message_id")).subquery()
    message = candidates.c.message_id
    share = MAX_HISTORICAL_FACTS // len(message_ids)
    overflow = matching(message).correlate(candidates).offset(share).limit(1).exists()
    complete = set(await session.scalars(select(message).where(~overflow)))
    larger = message_ids - complete
    if larger:
        # One more message can use a full probe. Prefer a potential veto and
        # the message least represented in the initial bounded sample.
        counts = Counter(sampled)
        first = min(larger, key=lambda m: (m not in preferred, counts[m], m))
        exceeds = matching(literal(first)).offset(MAX_HISTORICAL_FACTS).limit(1).exists()
        if not await session.scalar(select(exceeds)):
            complete.add(first)
    return complete


def _within_budget(costs: dict[str, set[int]], preferred: set[str]) -> set[str]:
    """Select whole histories. Shared envelopes cost one payload across all messages."""
    selected, used = set(), set()
    for message in sorted(costs, key=lambda m: (m not in preferred, len(costs[m]), m)):
        required = costs[message] - used
        if len(required) <= MAX_HISTORICAL_FACTS - len(used):
            selected.add(message)
            used.update(required)
    return selected


async def _projection_rows(session: AsyncSession, query: Select, table, sources: Select) -> tuple[list, bool]:
    # Only compact identifiers and a hint about potential vetoes are sampled.
    # Fetch full projections once, across all selected messages together.
    message = table.provider_message_id
    probe = query.with_only_columns(message, table.id, table.meta_error_code, maintain_column_froms=True)
    sample = (await session.execute(probe.limit(2 * MAX_HISTORICAL_FACTS + 1))).all()
    if not sample:
        return [], True
    large = len(sample) > 2 * MAX_HISTORICAL_FACTS
    if large:
        candidates = sources.limit(MAX_HISTORICAL_FACTS + 1).subquery()
        has_facts = probe.where(message == candidates.c.message_id).correlate(candidates).exists()
        ids = set(await session.scalars(select(candidates.c.message_id).where(has_facts)))
        preferred = {m for m, _, code in sample if code in DELIVERY_PERMANENT_ERROR_CODES}
        readable = await _probe_histories(
            session, ids, lambda m: probe.where(message == m), preferred, [r[0] for r in sample]
        )
        sample = (await session.execute(probe.where(message.in_(readable)).limit(2 * MAX_HISTORICAL_FACTS + 1))).all()
        if len(sample) > 2 * MAX_HISTORICAL_FACTS:
            return [], False
    costs = defaultdict(set)
    for m, row_id, _ in sample:
        costs[m].add(row_id)
    preferred = {m for m, _, code in sample if code in DELIVERY_PERMANENT_ERROR_CODES}
    selected = _within_budget(costs, preferred)
    if not selected:
        return [], False
    complete = not large and selected == costs.keys()
    selected_query = query if complete else query.where(message.in_(selected))
    # READ COMMITTED can acquire another projection after sampling the keys.
    # Count the overflow sentinel in PostgreSQL, without transferring its data.
    limited = selected_query.limit(MAX_HISTORICAL_FACTS + 1).subquery()
    rows = (await session.execute(select(*limited.c, func.count().over()).limit(MAX_HISTORICAL_FACTS))).all()
    if rows and rows[0][-1] > MAX_HISTORICAL_FACTS:
        return [], False
    return [row[:-1] for row in rows], complete


# Returns, for each signed event, the message IDs of this lookup it carries.
# Which messages an event accounts for has to be known BEFORE its payload is
# read: under READ COMMITTED the envelope can be retained away between the two
# reads, and then only the messages that event spoke for become unprovable.
# Treating the whole lookup as unprovable discarded evidence that was still
# there, and the message whose own proof vanished is the one that must wait.
_SIGNED_HITS = f"""
    SELECT id, owners.messages, owners.relevant
    FROM whatsapp_events
    CROSS JOIN LATERAL (
        SELECT array_agg(DISTINCT message_id) AS messages,
               array_agg(DISTINCT message_id) FILTER (WHERE kind IS DISTINCT FROM 'sent') AS relevant
        FROM (
            SELECT btrim(st->>'id', :whitespace) AS message_id, st->>'status' AS kind
            FROM jsonb_path_query(payload, '$.entry[*].changes[*].value.statuses[*]') AS st
            WHERE jsonb_typeof(st->'id') = 'string'
        ) AS statuses
        WHERE message_id = ANY(CAST(:ids AS text[]))
    ) AS owners
    WHERE {keys.SIGNED_PROCESSED} AND wa_status_id_keys_v1(payload) &&
          ARRAY(SELECT md5(m) FROM unnest(CAST(:ids AS text[])) AS m)
          AND owners.messages IS NOT NULL
    LIMIT :limit
"""


async def _signed_repeats(session: AsyncSession, facts: Collection[Receipt]) -> Repeats:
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
    hits = text(_SIGNED_HITS).bindparams(limit=limit, whitespace=keys.WHITESPACE)
    found = (await session.execute(hits, {"ids": sorted(message_ids)})).all()
    preferred = {f.message_id for f in facts if f.code in DELIVERY_PERMANENT_ERROR_CODES}
    if len(found) == limit:
        readable = await _probe_histories(
            session,
            message_ids,
            lambda m: signed.where(message_keys.op("&&")(array([func.md5(m)]))),
            preferred,
            [m for row in found for m in row.messages],
        )
        result.incomplete_messages = message_ids - readable
        if not readable:
            return result
        sampled = {row.id: set(row.messages) & readable for row in found}
        found = (await session.execute(hits, {"ids": sorted(readable)})).all()
        for vanished in sampled.keys() - {row.id for row in found}:
            result.incomplete_messages.update(sampled[vanished])
        if len(found) == limit:
            result.incomplete_messages = message_ids
            return result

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
    selected = _within_budget(readable_costs, preferred)
    result.incomplete_messages.update(readable_costs.keys() - selected)
    event_ids = set().union(*(costs[m] for m in selected))
    batch = [row for row in found if row.id in event_ids]
    if compact:
        neutral = {row.id: set(row.messages) & selected for row in found if row.id not in event_ids}
        if neutral:
            retained = set(await session.scalars(signed.where(WhatsAppEvent.id.in_(neutral))))
            for missing in neutral.keys() - retained:
                result.incomplete_messages.update(neutral[missing])
    await _apply_signed_batch(session, batch, by_identity, result)
    return result


async def _apply_signed_batch(session: AsyncSession, batch: list, by_identity: dict, result: Repeats) -> None:
    """Read and classify one bounded batch of retained payloads."""
    if not batch:
        return
    accounted = {row.id: set(row.messages) for row in batch}
    # Transfer and parse at most one budget of payloads per batch, even on
    # overflow. Reapply authenticity and detect retention between the two reads.
    events = list(
        await session.scalars(
            select(WhatsAppEvent).where(WhatsAppEvent.id.in_(list(accounted)), text(keys.SIGNED_PROCESSED))
        )
    )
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


async def verified_primary_failures(
    session: AsyncSession, query: Select, sources: Select
) -> tuple[set[tuple[str, bool, int | None]], set[int]]:
    facts, complete = await _projection_rows(session, query, Failure, sources)
    rows = {
        Receipt(*fields): (
            fact_id,
            signed,
            PrimaryEvidence(route, proven, delivered_at, delivery_source, read_at, read_source),
        )
        for *fields, fact_id, signed, route, proven, delivered_at, delivery_source, read_at, read_source in facts
    }
    repeats = await _signed_repeats(session, [r for r, (_, signed, _) in rows.items() if not signed])
    signed_ids = set()
    for receipt, (fact_id, signed, _) in rows.items():
        if signed:
            repeats.exact.add(receipt)
            signed_ids.add(fact_id)
    source_ids = {
        source for receipt in repeats.exact for _, source in rows[receipt][2].marked_sources() if source is not None
    }
    events = {}
    if source_ids:
        events = {e.id: e for e in await session.scalars(select(WhatsAppEvent).where(WhatsAppEvent.id.in_(source_ids)))}
    verified = set()
    for receipt in repeats.exact:
        evidence = rows[receipt][2]
        confirmed = evidence.failure_is_confirmed(receipt, events)
        state = DELIVERY_FAILURE_MATCH_CONFIRMED if confirmed else DELIVERY_FAILURE_MATCH_UNPROVEN
        verified.add((state, evidence.route_proven, receipt.code))
    if not complete or repeats.incomplete_messages or repeats.uncertain:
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
    repeats = await _signed_repeats(session, by_receipt.keys())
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
    repeats = await _signed_repeats(session, unverified)
    if repeats.incomplete_messages:
        return None
    return verified | {r.message_id for r in repeats.exact | repeats.uncertain}
