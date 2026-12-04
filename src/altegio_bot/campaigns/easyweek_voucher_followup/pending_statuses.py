"""Hold scheduled claims behind exact WhatsApp statuses awaiting inbox processing.

The inbox worker remains the only consumer and classifier. Read the existing
queue, including events accepted by an older API, without projecting history.
The final claim and ingress serialize on message IDs after their consent locks.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from typing import Any

from sqlalchemy import and_, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from altegio_bot.campaigns.easyweek_voucher_followup.historical_primary_failures import retained_failure_ids
from altegio_bot.campaigns.easyweek_voucher_followup.send_identity import SCHEDULED_POST_ADMITTED
from altegio_bot.campaigns.easyweek_voucher_production.delivery_evidence import lock_primary_attempt_route
from altegio_bot.models import whatsapp_status_keys_v1 as status_keys
from altegio_bot.models.models import (
    DELIVERY_FAILURE_SOURCE_CALLBACK,
    FOLLOWUP_SEND_CLAIMED,
    FOLLOWUP_SEND_UNKNOWN,
    INBOUND_AUTHENTICITY_SIGNED,
    INBOUND_AUTHENTICITY_UNVERIFIED,
    PROVIDER_EASYWEEK,
    VOUCHER_PRODUCTION_ITEM_SEND_CLAIMED,
)
from altegio_bot.models.models import (
    EasyWeekVoucherFollowupSend as Send,
)
from altegio_bot.models.models import (
    EasyWeekVoucherProductionBatchAttempt as Attempt,
)
from altegio_bot.models.models import (
    EasyWeekVoucherProductionBatchItem as Item,
)
from altegio_bot.webhooks.common import list_or_empty, mapping_or_empty
from altegio_bot.whatsapp_consent import recipient_route_digest, sender_route_digest

PENDING_STATUS = "followup_source_status_pending"
STATUS_SCAN_LIMIT = "followup_status_scan_limit"
# Bounds per recipient, independent of other branches and unrelated messages.
MAX_RELATED_IDS = 256
MAX_STATUS_VARIANTS = 256


async def lock_status_ids(session: AsyncSession, ids: Iterable[str]) -> None:
    # A bounded set of advisory buckets keeps even large multi-status deliveries
    # from exhausting PostgreSQL's lock table. Collisions can delay a lookup;
    # only an exact customer, ID and route can hold the scheduled position.
    keys = sorted({hashlib.sha256(value.encode("utf-8", errors="surrogatepass")).digest()[0] for value in ids})
    if keys:
        await session.execute(
            text(
                "SELECT pg_advisory_xact_lock(1730459653, key) FROM "
                "(SELECT key FROM unnest(CAST(:keys AS integer[])) AS key ORDER BY key) AS ordered"
            ),
            {"keys": keys},
        )


async def fence_ingress(session: AsyncSession, payload: dict[str, Any]) -> None:
    ids = set()
    for entry in list_or_empty(payload.get("entry")):
        for change in list_or_empty(mapping_or_empty(entry).get("changes")):
            value = mapping_or_empty(mapping_or_empty(change).get("value"))
            for status in list_or_empty(value.get("statuses")):
                status = mapping_or_empty(status)
                kind = str(status.get("status") or "").strip().lower()
                msg_id = status.get("id")
                if kind in ("delivered", "read", "failed") and isinstance(msg_id, str) and msg_id.strip():
                    ids.add(msg_id.strip())
    await lock_status_ids(session, ids)


# Iterate Meta value/status pairs together: a sender on another change is
# never the route of this status. Return only distinct attributable status
# variants. A failed inbox task remains evidence to resolve. A processed one
# has passed the baton to the ordinary receipt/failure ledger in its commit.
_QUEUED = text(f"""
    WITH matching_events AS MATERIALIZED (
        SELECT payload, inbound_authenticity FROM whatsapp_events
         WHERE {status_keys.PENDING}
           AND wa_status_id_keys_v1(payload) && ARRAY(SELECT md5(id) FROM unnest(CAST(:related AS text[])) AS id)
    ), statuses AS (
        SELECT CASE WHEN jsonb_typeof(v->'metadata'->'phone_number_id') = 'string'
                    THEN v->'metadata'->>'phone_number_id' END AS sender,
               CASE WHEN jsonb_typeof(s->'recipient_id') = 'string'
                    THEN s->>'recipient_id' END AS recipient,
               lower(btrim(s->>'status', :ws)) AS kind, btrim(s->>'id', :ws) AS message_id,
               e.inbound_authenticity
          FROM matching_events e,
               LATERAL jsonb_path_query(e.payload, '$.entry[*].changes[*].value') v,
               LATERAL jsonb_path_query(v, '$.statuses[*]') s
         WHERE jsonb_typeof(s->'id') = 'string'
    )
    SELECT DISTINCT s.sender, s.recipient,
           (s.kind = 'failed' OR (s.kind = 'read' AND s.message_id = :source_id)) AS allow_partial,
           CASE WHEN f.authenticity = '{INBOUND_AUTHENTICITY_UNVERIFIED}' THEN s.message_id END AS historical_id
      FROM statuses s
      LEFT JOIN LATERAL (
          SELECT p.authenticity FROM easyweek_voucher_production_delivery_failures p
           WHERE s.message_id = ANY(CAST(:primary_ids AS text[])) AND p.provider_message_id = s.message_id
             AND p.source = '{DELIVERY_FAILURE_SOURCE_CALLBACK}' AND p.attempt_id IS NOT NULL AND p.item_id IS NOT NULL
             AND p.observed_sender_digest = :sender_digest AND p.observed_recipient_digest = :recipient_digest
          UNION
          SELECT c.authenticity FROM easyweek_voucher_followup_callbacks c
           WHERE s.message_id = ANY(CAST(:followups AS text[])) AND c.provider_message_id = s.message_id
             AND c.kind = 'failed' AND c.send_id IS NOT NULL
             AND c.observed_sender_digest = :sender_digest AND c.observed_recipient_digest = :recipient_digest
      ) f ON s.kind IN ('delivered', 'read') AND s.inbound_authenticity = '{INBOUND_AUTHENTICITY_SIGNED}'
     WHERE (s.kind = 'read' AND s.message_id = :source_id)
        OR (s.kind = 'failed' AND s.message_id = ANY(CAST(:related AS text[])))
        OR f.authenticity IS NOT NULL
     LIMIT :limit
""")


async def pending_status_reason(
    session: AsyncSession, *, item: Item, sender_digest: str, recipient_digest: str | None, locking: bool
) -> str | None:
    same_customer = (
        Item.provider == PROVIDER_EASYWEEK,
        Item.company_id == item.company_id,
        Item.easyweek_customer_uuid == item.easyweek_customer_uuid,
    )
    primary_attempts = (
        select(Attempt.provider_message_id)
        .join(Item, Item.id == Attempt.item_id)
        .where(
            *same_customer,
            Attempt.batch_id == Item.batch_id,
            Attempt.slot == Item.slot,
            Attempt.sender_phone_number_id_digest == sender_digest,
            Attempt.recipient_digest == recipient_digest,
        )
    )
    primary = primary_attempts.where(Attempt.provider_message_id == Item.provider_message_id)
    related_sends = (
        select(Send.provider_message_id)
        .join(Item, Item.id == Send.source_item_id)
        .where(
            *same_customer,
            Send.easyweek_customer_uuid == item.easyweek_customer_uuid,
            Send.sender_digest == sender_digest,
            Send.recipient_digest == recipient_digest,
        )
    )
    if locking:
        # Outcome publication takes this same send row FOR UPDATE. A claim
        # either sees the published ID below, or precedes a late publication.
        # Scheduled admission already serializes the creation of new attempts.
        pending = related_sends.with_only_columns(Send.status).where(
            Send.provider_message_id.is_(None),
            Send.answered_at.is_(None),
            or_(
                and_(Send.run_id.is_not(None), Send.status == FOLLOWUP_SEND_CLAIMED),
                and_(
                    Send.schedule_item_id.is_not(None),
                    Send.status.in_((FOLLOWUP_SEND_CLAIMED, FOLLOWUP_SEND_UNKNOWN)),
                    Send.evidence.contains({SCHEDULED_POST_ADMITTED: True}),
                ),
            ),
        )
        unpublished = (
            await session.scalars(pending.order_by(Send.id).limit(MAX_RELATED_IDS + 1).with_for_update(of=Send))
        ).all()
        if len(unpublished) > MAX_RELATED_IDS:
            return STATUS_SCAN_LIMIT
        if FOLLOWUP_SEND_CLAIMED in unpublished:
            return PENDING_STATUS
        # A recovered, unanswered handoff may never return. The lock fixes
        # its order with this claim without turning it into a permanent veto.
    other = related_sends.where(Send.provider_message_id.is_not(None))
    # Keep the two ID sets bounded. A follow-up provider_message_id is unique,
    # so a failed callback for such an ID belongs to this specific earlier send.
    primary_ids = set(await session.scalars(primary.distinct().limit(MAX_RELATED_IDS + 1)))
    followup_ids = set(await session.scalars(other.limit(MAX_RELATED_IDS + 1)))
    ids = primary_ids | followup_ids
    ids.add(item.provider_message_id)
    if len(ids) > MAX_RELATED_IDS:
        return STATUS_SCAN_LIMIT
    if locking:
        await lock_status_ids(session, ids)
        # The status locks cover only the IDs that already existed. Order new
        # primary claims and late publication against this check too. If a
        # publication beat the route lock, its ID needs its own ingress fence
        # on the next pass. Taking extra buckets out of order could deadlock.
        await lock_primary_attempt_route(session, item, sender_digest, recipient_digest)
        changed = primary_attempts.where(
            or_(
                and_(
                    Item.status == VOUCHER_PRODUCTION_ITEM_SEND_CLAIMED,
                    Item.outbound_intent_uuid == Attempt.intent_uuid,
                    Item.provider_message_id.is_(None),
                    Attempt.provider_message_id.is_(None),
                ),
                and_(Attempt.provider_message_id == Item.provider_message_id, Attempt.provider_message_id.not_in(ids)),
            )
        )
        if await session.scalar(select(changed.exists())):
            return PENDING_STATUS
    variants = (
        await session.execute(
            _QUEUED,
            {
                "source_id": item.provider_message_id,
                "related": sorted(ids),
                "primary_ids": sorted(primary_ids),
                "followups": sorted(followup_ids),
                "sender_digest": sender_digest,
                "recipient_digest": recipient_digest,
                "ws": status_keys.WHITESPACE,
                "limit": MAX_STATUS_VARIANTS + 1,
            },
        )
    ).all()
    historical_ids = set()
    for sender, recipient, allow_partial, historical_id in variants:
        observed_sender = sender_route_digest(sender)
        observed_recipient = recipient_route_digest(recipient)
        if observed_sender not in (None, sender_digest) or observed_recipient not in (None, recipient_digest):
            continue
        if allow_partial:
            return PENDING_STATUS
        if observed_sender is not None and observed_recipient is not None:
            if historical_id is None:
                return PENDING_STATUS
            historical_ids.add(historical_id)
    if historical_ids:
        # The positive receipt is still pending, but an older worker may
        # already have processed a signed repeat of this exact failure.
        retained = await retained_failure_ids(
            session,
            primary_ids=primary_ids & historical_ids,
            followup_ids=followup_ids & historical_ids,
            sender_digest=sender_digest,
            recipient_digest=recipient_digest,
        )
        if retained is None:
            return STATUS_SCAN_LIMIT
        if retained:
            return PENDING_STATUS
    return STATUS_SCAN_LIMIT if len(variants) > MAX_STATUS_VARIANTS else None
