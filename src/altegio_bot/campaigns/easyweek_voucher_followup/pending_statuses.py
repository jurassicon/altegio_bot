"""Hold scheduled claims behind exact WhatsApp statuses awaiting inbox processing.

The inbox worker remains the only consumer and classifier. Read the existing
queue, including events accepted by an older API, without projecting history.
The final claim and ingress serialize on message IDs after their consent locks.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from typing import Any

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from altegio_bot.models.models import (
    PROVIDER_EASYWEEK,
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
                if kind in ("read", "failed") and isinstance(msg_id, str) and msg_id.strip():
                    ids.add(msg_id.strip())
    await lock_status_ids(session, ids)


# Iterate Meta value/status pairs together: a sender on another change is
# never the route of this status. Return only distinct attributable status
# variants. A failed inbox task remains evidence to resolve. A processed one
# has passed the baton to the ordinary receipt/failure ledger in its commit.
_QUEUED = text("""
    SELECT DISTINCT
           CASE WHEN jsonb_typeof(v->'metadata'->'phone_number_id') = 'string'
                THEN v->'metadata'->>'phone_number_id' END AS sender,
           CASE WHEN jsonb_typeof(s->'recipient_id') = 'string'
                THEN s->>'recipient_id' END AS recipient
      FROM whatsapp_events e,
           LATERAL jsonb_path_query(e.payload, '$.entry[*].changes[*].value') v,
           LATERAL jsonb_path_query(v, '$.statuses[*]') s
     WHERE e.status NOT IN ('processed', 'ignored')
       AND jsonb_path_exists(e.payload, '$.entry[*].changes[*].value.statuses[*]')
       AND jsonb_typeof(s->'id') = 'string'
       AND (
         (lower(btrim(s->>'status', :ws)) = 'read' AND btrim(s->>'id', :ws) = :source_id)
         OR
         (lower(btrim(s->>'status', :ws)) = 'failed' AND btrim(s->>'id', :ws) = ANY(CAST(:related AS text[])))
       )
     LIMIT :limit
""")

# Match the ingress/worker's str.strip() after the JSON has been sanitized.
_WHITESPACE = "".join(
    chr(cp)
    for cp in (
        *range(9, 14),
        *range(28, 33),
        0x85,
        0xA0,
        0x1680,
        *range(0x2000, 0x200B),
        0x2028,
        0x2029,
        0x202F,
        0x205F,
        0x3000,
    )
)


async def pending_status_reason(
    session: AsyncSession, *, item: Item, sender_digest: str, recipient_digest: str | None, locking: bool
) -> str | None:
    same_customer = (
        Item.provider == PROVIDER_EASYWEEK,
        Item.company_id == item.company_id,
        Item.easyweek_customer_uuid == item.easyweek_customer_uuid,
    )
    primary = (
        select(Attempt.provider_message_id)
        .join(Item, Item.id == Attempt.item_id)
        .where(
            *same_customer,
            Attempt.batch_id == Item.batch_id,
            Attempt.slot == Item.slot,
            Attempt.sender_phone_number_id_digest == sender_digest,
            Attempt.recipient_digest == recipient_digest,
            Attempt.provider_message_id == Item.provider_message_id,
        )
    )
    other = (
        select(Send.provider_message_id)
        .join(Item, Item.id == Send.source_item_id)
        .where(
            *same_customer,
            Send.easyweek_customer_uuid == item.easyweek_customer_uuid,
            Send.sender_digest == sender_digest,
            Send.recipient_digest == recipient_digest,
            Send.provider_message_id.is_not(None),
        )
    )
    ids = set(await session.scalars(primary.union(other).limit(MAX_RELATED_IDS + 1)))
    ids.add(item.provider_message_id)
    if len(ids) > MAX_RELATED_IDS:
        return STATUS_SCAN_LIMIT
    if locking:
        await lock_status_ids(session, ids)
    variants = (
        await session.execute(
            _QUEUED,
            {
                "source_id": item.provider_message_id,
                "related": sorted(ids),
                "ws": _WHITESPACE,
                "limit": MAX_STATUS_VARIANTS + 1,
            },
        )
    ).all()
    if any(
        sender_route_digest(sender) in (None, sender_digest)
        and recipient_route_digest(recipient) in (None, recipient_digest)
        for sender, recipient in variants
    ):
        return PENDING_STATUS
    return STATUS_SCAN_LIMIT if len(variants) > MAX_STATUS_VARIANTS else None
