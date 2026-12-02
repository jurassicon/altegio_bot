"""Resolve callback signatures lost to older workers' first-write-wins fact keys."""

from collections import defaultdict
from collections.abc import Collection
from dataclasses import dataclass, field
from datetime import datetime
from typing import NamedTuple

from sqlalchemy import Select, literal, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from altegio_bot.models import whatsapp_status_keys_v1 as keys
from altegio_bot.models.models import (
    DELIVERY_FAILURE_MATCH_CONFIRMED,
    DELIVERY_FAILURE_MATCH_UNPROVEN,
    DELIVERY_FAILURE_SOURCE_CALLBACK,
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


async def _signed_repeats(session: AsyncSession, facts: Collection[Receipt]) -> Repeats | None:
    """A missing time can hold admission, but cannot prove an otherwise different fact."""
    if len(facts) > MAX_HISTORICAL_FACTS:
        return None
    result = Repeats()
    if not facts:
        return result
    by_identity = defaultdict(set)
    for fact in facts:
        by_identity[fact[:-1]].add(fact)
    message_ids = {f.message_id for f in facts}
    events = await session.scalars(
        select(WhatsAppEvent)
        .where(
            text(keys.SIGNED_PROCESSED),
            text("wa_status_id_keys_v1(payload) && ARRAY(SELECT md5(id) FROM unnest(CAST(:ids AS text[])) AS id)"),
        )
        .limit(MAX_HISTORICAL_FACTS + 1),
        {"ids": sorted(message_ids)},
    )
    for index, event in enumerate(events):
        if index == MAX_HISTORICAL_FACTS:
            return None
        if is_chatwoot_sourced(event, event.payload):
            continue
        for status in extract_statuses(event.payload, observed_at=event.received_at):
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


async def verified_primary_failures(session: AsyncSession, unsigned_facts: Select) -> set[tuple[str, bool, int | None]]:
    facts = (await session.execute(unsigned_facts.limit(MAX_HISTORICAL_FACTS + 1))).all()
    if len(facts) > MAX_HISTORICAL_FACTS:
        return {UNKNOWN}
    states = {}
    for *identity, route_proven, has_success in facts:
        receipt = Receipt(*identity)
        state = (
            DELIVERY_FAILURE_MATCH_CONFIRMED if route_proven and not has_success else DELIVERY_FAILURE_MATCH_UNPROVEN
        )
        states[receipt] = (state, route_proven, receipt.code)
    repeats = await _signed_repeats(session, states.keys())
    if repeats is None:
        return {UNKNOWN}
    verified = {states[r] for r in repeats.exact}
    if repeats.uncertain:
        verified.add(UNKNOWN)
    return verified


async def historical_callback_ids(session: AsyncSession, unverified: Select) -> tuple[set[int], set[int]] | None:
    rows = (await session.execute(unverified.limit(MAX_HISTORICAL_FACTS + 1))).all()
    if len(rows) > MAX_HISTORICAL_FACTS:
        return None
    by_receipt = {Receipt(*fields): fact_id for *fields, fact_id in rows}
    repeats = await _signed_repeats(session, by_receipt.keys())
    if repeats is None:
        return None
    return {by_receipt[r] for r in repeats.exact}, {by_receipt[r] for r in repeats.uncertain}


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
    if repeats is None:
        return None
    return verified | {r.message_id for r in repeats.exact | repeats.uncertain}
