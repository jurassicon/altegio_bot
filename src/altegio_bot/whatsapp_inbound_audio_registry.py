"""The durable claim that gives ONE caller the right to deliver one audio.

A customer's voice note must appear in the operator's Chatwoot conversation
exactly once. The problem is not knowing what Chatwoot holds — it is that
nobody can find out in time:

* a bounded page walk of a long conversation runs out of budget, and treating
  "I could not read far enough" as a reason to refuse would mean a first
  recording never arrives in a busy chat;
* an EMPTY answer moments after a timed-out POST is not evidence either, since
  Chatwoot may have accepted the upload and still be committing it.

So the right to POST is decided here instead, before the request leaves, by a
single ``INSERT ... ON CONFLICT DO NOTHING`` on
``(chatwoot_installation_id, provider_message_id)``. Exactly one caller inserts
the row; everybody else is told to reconcile against the conversation that row
names, and never to post.

Every function runs in its OWN short transaction, taken from the session maker
rather than from the caller's session, and that is the whole point: the event
transaction rolls back on failure and the process can die mid-attempt, while
this row has to survive both. It is the same reason the inbound consent write
and the mirror registry write live in transactions of their own. Nothing here
holds a lock across an HTTP call and nothing here touches ``whatsapp_events``.

This module talks to ``altegio_bot``'s own PostgreSQL. It never touches
Chatwoot's database, and it never logs a token, a URL, a phone number or any
message content — only stable technical reason codes and numeric ids.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import delete, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from altegio_bot.models.models import WhatsAppInboundAudioDelivery

logger = logging.getLogger(__name__)

CLAIM_CONSTRAINT = "uq_wa_inbound_audio_delivery_installation_message"

# Reason codes are stored in a String(64) column; a longer one is truncated here
# rather than failing the write that records WHY something could not be settled.
_REASON_MAX_CHARS = 64


def _positive_int(value: Any) -> int | None:
    """A usable Chatwoot id: a positive integer and not a bool."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if value > 0 else None


def _key(installation_id: str | None, provider_message_id: str | None) -> tuple[str, str] | None:
    installation = (installation_id or "").strip()
    wamid = (provider_message_id or "").strip()
    if not installation or not wamid:
        return None
    return installation, wamid


@dataclass(frozen=True)
class AudioDeliveryClaim:
    """Whether this caller may create the message, and what is known already.

    ``granted`` is the right to POST, and only the caller that inserted the row
    has it. A caller without it has learnt that an attempt was already begun:

    * ``chatwoot_message_id`` set — that attempt is SETTLED and the message is
      proven. Adopt the id and the conversation; make no request.
    * ``chatwoot_message_id is None`` — the earlier attempt's outcome is
      unknown. Reconcile ``conversation_id`` and, if that does not find the
      message, leave a diagnosable state. Never post.

    ``conversation_id`` is always the conversation the ATTEMPT targeted, not the
    one this caller just resolved. Re-resolving could pick a different thread
    and then look for the recording in the wrong place.
    """

    granted: bool
    conversation_id: int
    inbox_id: int | None
    chatwoot_message_id: int | None
    attempt_started_at: datetime | None


@dataclass(frozen=True)
class UnsettledAudioDelivery:
    """One attempt that was begun and whose outcome was never established."""

    provider_message_id: str
    conversation_id: int
    inbox_id: int | None
    attempt_started_at: datetime
    last_reason: str | None


async def claim_audio_delivery(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    installation_id: str | None,
    provider_message_id: str | None,
    conversation_id: Any,
    inbox_id: Any = None,
) -> AudioDeliveryClaim | None:
    """Take the right to deliver one audio, or report who already has it.

    Returns ``None`` when the inputs cannot form a claim — no installation
    namespace, no wamid, no usable conversation. The caller must then refuse to
    deliver: posting without a claim is posting without the one guarantee that
    keeps a redelivery from creating a second recording.

    The conflicting insert is not a lost race to be retried. PostgreSQL makes
    ``ON CONFLICT DO NOTHING`` wait on an uncommitted conflicting key, so by the
    time it reports no row the other transaction has committed (and if it rolled
    back, this insert succeeded instead). The row read afterwards is therefore
    the winner's, not a guess.
    """
    key = _key(installation_id, provider_message_id)
    conversation = _positive_int(conversation_id)
    if key is None or conversation is None:
        return None
    installation, wamid = key

    async with session_maker() as session:
        async with session.begin():
            inserted = (
                await session.execute(
                    pg_insert(WhatsAppInboundAudioDelivery)
                    .values(
                        chatwoot_installation_id=installation,
                        provider_message_id=wamid,
                        chatwoot_conversation_id=conversation,
                        chatwoot_inbox_id=_positive_int(inbox_id),
                    )
                    .on_conflict_do_nothing(constraint=CLAIM_CONSTRAINT)
                    .returning(WhatsAppInboundAudioDelivery.id)
                )
            ).scalar_one_or_none()

            if inserted is not None:
                return AudioDeliveryClaim(
                    granted=True,
                    conversation_id=conversation,
                    inbox_id=_positive_int(inbox_id),
                    chatwoot_message_id=None,
                    attempt_started_at=None,
                )

            existing = (
                await session.execute(
                    select(
                        WhatsAppInboundAudioDelivery.chatwoot_conversation_id,
                        WhatsAppInboundAudioDelivery.chatwoot_inbox_id,
                        WhatsAppInboundAudioDelivery.chatwoot_message_id,
                        WhatsAppInboundAudioDelivery.attempt_started_at,
                    ).where(
                        WhatsAppInboundAudioDelivery.chatwoot_installation_id == installation,
                        WhatsAppInboundAudioDelivery.provider_message_id == wamid,
                    )
                )
            ).one_or_none()

    if existing is None:
        # The conflicting row is gone, which only a release can do — a proven
        # refusal rolling the attempt back. Nothing is assumed about it: the
        # caller refuses this pass, and the next delivery claims cleanly.
        logger.info("inbound_audio_claim: conflicting attempt disappeared, refusing this pass")
        return None

    return AudioDeliveryClaim(
        granted=False,
        conversation_id=int(existing[0]),
        inbox_id=_positive_int(existing[1]),
        chatwoot_message_id=_positive_int(existing[2]),
        attempt_started_at=existing[3],
    )


async def find_settled_audio_delivery(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    installation_id: str | None,
    provider_message_id: str | None,
) -> tuple[int, int] | None:
    """``(conversation_id, message_id)`` of an attempt already PROVEN, or None.

    A read-only short cut asked before anything is downloaded: a redelivery of a
    wamid that is already settled needs no media, no claim and no request to
    Chatwoot. Only a complete, positive pair counts; an unsettled row is not an
    answer and is left to :func:`claim_audio_delivery`.
    """
    key = _key(installation_id, provider_message_id)
    if key is None:
        return None
    installation, wamid = key

    async with session_maker() as session:
        row = (
            await session.execute(
                select(
                    WhatsAppInboundAudioDelivery.chatwoot_conversation_id,
                    WhatsAppInboundAudioDelivery.chatwoot_message_id,
                ).where(
                    WhatsAppInboundAudioDelivery.chatwoot_installation_id == installation,
                    WhatsAppInboundAudioDelivery.provider_message_id == wamid,
                    WhatsAppInboundAudioDelivery.chatwoot_message_id.is_not(None),
                )
            )
        ).one_or_none()

    if row is None:
        return None
    conversation_id = _positive_int(row[0])
    message_id = _positive_int(row[1])
    if conversation_id is None or message_id is None:
        return None
    return conversation_id, message_id


async def settle_audio_delivery(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    installation_id: str | None,
    provider_message_id: str | None,
    chatwoot_message_id: Any,
    settled_at: datetime,
) -> bool:
    """Record the message an attempt actually created. Idempotent.

    Returns ``True`` when this call settled the row. ``False`` means there was
    nothing to settle: no claim, or one somebody else already settled — both of
    which are fine, because the first proof wins and a second one cannot
    contradict it without naming a different message, which this never writes.
    """
    key = _key(installation_id, provider_message_id)
    message_id = _positive_int(chatwoot_message_id)
    if key is None or message_id is None:
        return False
    installation, wamid = key

    async with session_maker() as session:
        async with session.begin():
            result = await session.execute(
                update(WhatsAppInboundAudioDelivery)
                .where(
                    WhatsAppInboundAudioDelivery.chatwoot_installation_id == installation,
                    WhatsAppInboundAudioDelivery.provider_message_id == wamid,
                    # Only an unsettled row. The first proof wins.
                    WhatsAppInboundAudioDelivery.chatwoot_message_id.is_(None),
                )
                .values(
                    chatwoot_message_id=message_id,
                    settled_at=settled_at,
                    last_reason=None,
                )
            )
            return bool(result.rowcount)


async def record_audio_delivery_reason(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    installation_id: str | None,
    provider_message_id: str | None,
    reason: str,
) -> bool:
    """Leave a diagnosable reason on an attempt that is still unsettled.

    This is the state an operator reads when a recording did not arrive and no
    second POST was made. It never touches a settled row, so the record of a
    delivered message cannot be overwritten by a later pass that failed.
    """
    key = _key(installation_id, provider_message_id)
    if key is None:
        return False
    installation, wamid = key

    async with session_maker() as session:
        async with session.begin():
            result = await session.execute(
                update(WhatsAppInboundAudioDelivery)
                .where(
                    WhatsAppInboundAudioDelivery.chatwoot_installation_id == installation,
                    WhatsAppInboundAudioDelivery.provider_message_id == wamid,
                    WhatsAppInboundAudioDelivery.chatwoot_message_id.is_(None),
                )
                .values(last_reason=reason[:_REASON_MAX_CHARS])
            )
            return bool(result.rowcount)


async def release_audio_delivery_claim(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    installation_id: str | None,
    provider_message_id: str | None,
) -> bool:
    """Roll an attempt back, and ONLY after a proven refusal.

    Chatwoot answering 4xx means it created nothing, so removing the row
    restores the state from before the attempt and a later redelivery may try
    again. Calling this on an unknown outcome would be the bug the claim exists
    to prevent, which is why it refuses a settled row and why no caller reaches
    it from the unknown-outcome path.
    """
    key = _key(installation_id, provider_message_id)
    if key is None:
        return False
    installation, wamid = key

    async with session_maker() as session:
        async with session.begin():
            result = await session.execute(
                delete(WhatsAppInboundAudioDelivery).where(
                    WhatsAppInboundAudioDelivery.chatwoot_installation_id == installation,
                    WhatsAppInboundAudioDelivery.provider_message_id == wamid,
                    WhatsAppInboundAudioDelivery.chatwoot_message_id.is_(None),
                )
            )
            return bool(result.rowcount)


async def unsettled_audio_deliveries(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    installation_id: str | None,
    started_before: datetime,
    limit: int,
) -> list[UnsettledAudioDelivery]:
    """Attempts of THIS installation begun before *started_before* and unsettled.

    ``started_before`` keeps the recovery pass off attempts that may still be
    running in another worker pass right now: a claim taken a second ago is not
    a crashed delivery, it is a delivery. Plain values are returned rather than
    ORM rows, so nothing is read after its session closes.
    """
    installation = (installation_id or "").strip()
    if not installation or limit <= 0:
        return []

    async with session_maker() as session:
        rows = (
            (
                await session.execute(
                    select(WhatsAppInboundAudioDelivery)
                    .where(
                        WhatsAppInboundAudioDelivery.chatwoot_installation_id == installation,
                        WhatsAppInboundAudioDelivery.chatwoot_message_id.is_(None),
                        WhatsAppInboundAudioDelivery.attempt_started_at < started_before,
                    )
                    .order_by(WhatsAppInboundAudioDelivery.attempt_started_at.asc())
                    .limit(limit)
                )
            )
            .scalars()
            .all()
        )

    return [
        UnsettledAudioDelivery(
            provider_message_id=str(row.provider_message_id),
            conversation_id=int(row.chatwoot_conversation_id),
            inbox_id=_positive_int(row.chatwoot_inbox_id),
            attempt_started_at=row.attempt_started_at,
            last_reason=row.last_reason,
        )
        for row in rows
    ]


__all__ = [
    "AudioDeliveryClaim",
    "UnsettledAudioDelivery",
    "claim_audio_delivery",
    "find_settled_audio_delivery",
    "record_audio_delivery_reason",
    "release_audio_delivery_claim",
    "settle_audio_delivery",
    "unsettled_audio_deliveries",
]
