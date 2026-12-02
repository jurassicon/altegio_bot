"""Read signed originals for primary failure facts deduplicated by older workers."""

from datetime import datetime

from sqlalchemy import Select, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from altegio_bot.models import whatsapp_status_keys_v1 as keys
from altegio_bot.models.models import (
    DELIVERY_FAILURE_MATCH_CONFIRMED,
    DELIVERY_FAILURE_MATCH_UNPROVEN,
    WhatsAppEvent,
)
from altegio_bot.services.meta_error_classifier import parse_meta_error_code
from altegio_bot.webhooks.whatsapp_statuses import extract_statuses
from altegio_bot.whatsapp_consent import is_chatwoot_sourced, recipient_route_digest, sender_route_digest

MAX_HISTORICAL_FACTS = 256


async def verified_primary_failures(
    session: AsyncSession,
    unsigned_facts: Select[tuple[str, datetime | None, int | None, str | None, str | None, bool, bool]],
) -> set[tuple[str, bool, int | None]]:
    """Match exactly the fields used by the old fact_key, without projecting the inbox again."""
    facts = (await session.execute(unsigned_facts.limit(MAX_HISTORICAL_FACTS + 1))).all()
    unknown = (DELIVERY_FAILURE_MATCH_UNPROVEN, False, None)
    if not facts:
        return set()
    if len(facts) > MAX_HISTORICAL_FACTS:
        return {unknown}

    by_identity = {}
    for message_id, event_at, code, sender, recipient, route_proven, has_success in facts:
        # The original ledger treats a failure on a delivered/read primary
        # voucher as contradictory. A signature cannot resolve that conflict.
        state = (
            DELIVERY_FAILURE_MATCH_CONFIRMED if route_proven and not has_success else DELIVERY_FAILURE_MATCH_UNPROVEN
        )
        by_identity[message_id, event_at, code, sender, recipient] = (state, route_proven, code)
    message_ids = {key[0] for key in by_identity}
    events = await session.scalars(
        select(WhatsAppEvent)
        .where(
            text(keys.SIGNED_PROCESSED),
            text("wa_status_id_keys_v1(payload) && ARRAY(SELECT md5(id) FROM unnest(CAST(:ids AS text[])) AS id)"),
        )
        .limit(MAX_HISTORICAL_FACTS + 1),
        {"ids": sorted(message_ids)},
    )
    verified = set()
    for index, event in enumerate(events):
        if index == MAX_HISTORICAL_FACTS:
            verified.add(unknown)
            break
        if is_chatwoot_sourced(event, event.payload):
            continue
        for status in extract_statuses(event.payload, observed_at=event.received_at):
            if status["status"] != "failed" or status["provider_message_id"] not in message_ids:
                continue
            identity = (
                status["provider_message_id"],
                status["event_at"],
                parse_meta_error_code(status["error_code"]),
                sender_route_digest(status["phone_number_id"]),
                recipient_route_digest(status["recipient_id"]),
            )
            if identity in by_identity:
                verified.add(by_identity[identity])
    return verified
