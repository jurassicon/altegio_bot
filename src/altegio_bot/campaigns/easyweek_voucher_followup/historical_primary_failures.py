"""Resolve callback signatures lost to older workers' first-write-wins fact keys."""

from collections import defaultdict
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
from altegio_bot.services.meta_error_classifier import parse_meta_error_code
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


async def _small_histories(
    session: AsyncSession, message_ids: set[str], matching: Callable[[ColumnElement], Select]
) -> set[str]:
    """After a shared overflow, inspect only histories that fit in their share.

    The correlated existence probe skips at most budget // ids rows per ID.
    Its SQL, result size and total work bound do not scale as budget * ids.
    """
    if not 1 < len(message_ids) <= MAX_HISTORICAL_FACTS:
        return set()
    candidates = select(func.unnest(cast(sorted(message_ids), ARRAY(Text))).label("message_id")).subquery()
    message = candidates.c.message_id
    share = MAX_HISTORICAL_FACTS // len(message_ids)
    overflow = matching(message).correlate(candidates).offset(share).limit(1).exists()
    return set(await session.scalars(select(message).where(~overflow)))


async def _projection_rows(session: AsyncSession, query: Select, message, sources: Select) -> tuple[list, bool]:
    """Read at most one bounded batch of facts for each pass; never classify a truncated message."""
    rows = (await session.execute(query.limit(MAX_HISTORICAL_FACTS + 1))).all()
    if len(rows) <= MAX_HISTORICAL_FACTS:
        return list(rows), True
    probe = query.with_only_columns(literal(1), maintain_column_froms=True)
    # Enumerate prior sends, not distinct values across all of their ledger
    # rows. Each incoming message may have arbitrarily many callbacks.
    candidates = sources.limit(MAX_HISTORICAL_FACTS + 1).subquery()
    has_facts = probe.where(message == candidates.c.message_id).correlate(candidates).exists()
    ids = set(await session.scalars(select(candidates.c.message_id).where(has_facts)))
    complete = await _small_histories(session, ids, lambda candidate: probe.where(message == candidate))
    if not complete:
        return [], False
    rows = (await session.execute(query.where(message.in_(complete)).limit(MAX_HISTORICAL_FACTS + 1))).all()
    return (list(rows) if len(rows) <= MAX_HISTORICAL_FACTS else []), False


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
    hits = signed.where(
        text("wa_status_id_keys_v1(payload) && ARRAY(SELECT md5(id) FROM unnest(CAST(:ids AS text[])) AS id)")
    ).limit(MAX_HISTORICAL_FACTS + 1)
    ids = list(await session.scalars(hits, {"ids": sorted(message_ids)}))
    if len(ids) > MAX_HISTORICAL_FACTS:
        complete = await _small_histories(
            session, message_ids, lambda message: signed.where(message_keys.op("&&")(array([func.md5(message)])))
        )
        result.incomplete_messages = message_ids - complete
        if not complete:
            return result
        ids = list(await session.scalars(hits, {"ids": sorted(complete)}))
        if len(ids) > MAX_HISTORICAL_FACTS:
            result.incomplete_messages = message_ids
            return result
    if not ids:
        return result
    # Transfer and parse at most one budget of payloads, even on overflow.
    # Reapply authenticity and detect retention between the two reads.
    events = list(
        await session.scalars(select(WhatsAppEvent).where(WhatsAppEvent.id.in_(ids), text(keys.SIGNED_PROCESSED)))
    )
    if len(events) != len(ids):
        result.incomplete_messages = message_ids
        return result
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
    return result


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
    facts, complete = await _projection_rows(session, query, Failure.provider_message_id, sources)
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
    rows, complete = await _projection_rows(session, unverified, Callback.provider_message_id, sources)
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
