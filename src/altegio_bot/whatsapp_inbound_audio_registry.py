"""The durable claim that gives ONE caller the right to deliver one media file.

A customer's voice note or video must appear in the operator's Chatwoot
conversation exactly once. The problem is not knowing what Chatwoot holds — it
is that nobody can find out in time:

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

One registry for both media types, and the key is why
----------------------------------------------------
A wamid names one Meta message, and that message is either audio or video —
never both. So ``(installation, wamid)`` is already the right uniqueness scope
for every inbound media type, and a second table keyed the same way would add a
second recovery queue and a second set of constraints without protecting
anything the first one does not.

What the kind IS needed for is reconciliation: an attempt that was never proven
has to be looked for as the attachment TYPE it uploaded, so ``media_kind`` is
recorded with the claim and read back by the recovery pass. Deriving it later
from the event payload would not work — the event link is nullable, and the
payload of a rolled-back event transaction is exactly the thing recovery cannot
rely on.

The module, the functions and the table keep the ``audio`` spelling they were
born with. Renaming a shipped table and the rows already in it buys nothing
here, and keeping the names means the audio deliveries recorded before
``media_kind`` existed are read by the same code, through the same queries, with
no compatibility branch anywhere except the column's own backfilled default.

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

from sqlalchemy import and_, bindparam, delete, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from altegio_bot.models.models import WhatsAppEvent, WhatsAppInboundAudioDelivery

logger = logging.getLogger(__name__)

CLAIM_CONSTRAINT = "uq_wa_inbound_audio_delivery_installation_message"

# The inbound media types a claim may be taken for. `audio` is also the value
# the migration backfilled onto every row that predates the column, which is
# correct rather than a convention: until video existed this table could only
# ever hold audio deliveries.
MEDIA_KIND_AUDIO = "audio"
MEDIA_KIND_VIDEO = "video"
MEDIA_KINDS: frozenset[str] = frozenset({MEDIA_KIND_AUDIO, MEDIA_KIND_VIDEO})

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
    * ``refused_at`` set — the file was refused for good, and ``last_reason``
      says why. There is nothing to reconcile: no POST was made, so reading the
      conversation would answer "absent" and invite one.
    * both ``None`` — the earlier attempt's outcome is unknown. Reconcile
      ``conversation_id`` and, if that does not find the message, leave a
      diagnosable state. Never post.

    ``conversation_id`` is always the conversation the ATTEMPT targeted, not the
    one this caller just resolved. Re-resolving could pick a different thread
    and then look for the recording in the wrong place.
    """

    granted: bool
    conversation_id: int
    inbox_id: int | None
    chatwoot_message_id: int | None
    attempt_started_at: datetime | None
    # The media type the WINNING attempt is for, which on a conflict is the
    # other caller's and not this one's. A caller that asked about a video and
    # is told the recorded attempt is an audio has not found its own delivery,
    # and must not adopt that attempt's message id.
    media_kind: str
    # When the winning row recorded a FINAL refusal, and the reason it kept.
    # Read on a conflict for the same purpose `chatwoot_message_id` is: to tell
    # the caller that this file's answer is already written down, so it neither
    # posts nor reads the conversation.
    refused_at: datetime | None = None
    last_reason: str | None = None

    @property
    def refused(self) -> bool:
        return self.refused_at is not None


@dataclass(frozen=True)
class AudioDeliveryAttempt:
    """One recorded attempt to deliver an inbound audio into Chatwoot.

    ``settled`` is the question every caller actually asks. Unsettled does not
    mean "nothing was created": it means nobody has PROVEN what was created, so
    the only safe move is to read the conversation this attempt named.
    """

    provider_message_id: str
    conversation_id: int
    inbox_id: int | None
    chatwoot_message_id: int | None
    whatsapp_event_id: int | None
    attempt_started_at: datetime
    last_reason: str | None
    # Which attachment type this attempt uploaded, and therefore the only type
    # a reconciliation of it may accept as proof.
    media_kind: str
    # Whether the event this attempt names is the one it REPRESENTS. False for
    # a second file in the same delivery: its ids are not on that row, so a
    # recovery pass must settle the claim and leave the event alone.
    binds_event: bool = True
    # When this file was refused for good. Set means the row is FINAL and says
    # the file cannot be delivered — never that its POST outcome is unknown.
    refused_at: datetime | None = None

    @property
    def refused(self) -> bool:
        return self.refused_at is not None

    @property
    def final(self) -> bool:
        """Whether this row is the last word on the file, either way.

        What the continuation pass asks: a delivery it must not begin again.
        An attempt that is neither settled nor refused is NOT final — its POST
        may have landed, so the reconciliation owns it.
        """
        return self.settled or self.refused

    @property
    def settled(self) -> bool:
        return self.chatwoot_message_id is not None


async def claim_audio_delivery(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    installation_id: str | None,
    provider_message_id: str | None,
    conversation_id: Any,
    inbox_id: Any = None,
    whatsapp_event_id: Any = None,
    media_kind: str = MEDIA_KIND_AUDIO,
    binds_event: bool = True,
) -> AudioDeliveryClaim | None:
    """Take the right to deliver one media file, or report who already has it.

    Returns ``None`` when the inputs cannot form a claim — no installation
    namespace, no wamid, no usable conversation, or a ``media_kind`` outside
    :data:`MEDIA_KINDS`. The caller must then refuse to deliver: posting without
    a claim is posting without the one guarantee that keeps a redelivery from
    creating a second attachment.

    An unknown ``media_kind`` is refused rather than stored, and refused HERE
    rather than left to the table's check constraint: a claim whose recorded
    type nobody can reconcile against is worse than no claim at all, because it
    would occupy the key and then never be provable.

    ``media_kind`` defaults to ``"audio"`` so the audio call path reads exactly
    as it did, and so does every audio row already in the table.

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
    if media_kind not in MEDIA_KINDS:
        logger.error("inbound_media_claim: refusing a claim for an unknown media kind")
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
                        # The way back to the event. The wamid is not one: the
                        # worker stamps it inside the event transaction, so an
                        # attempt that outlived a rollback points at a row whose
                        # `whatsapp_message_id` is still NULL.
                        whatsapp_event_id=_positive_int(whatsapp_event_id),
                        media_kind=media_kind,
                        binds_event=bool(binds_event),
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
                    media_kind=media_kind,
                )

            existing = (
                await session.execute(
                    select(
                        WhatsAppInboundAudioDelivery.chatwoot_conversation_id,
                        WhatsAppInboundAudioDelivery.chatwoot_inbox_id,
                        WhatsAppInboundAudioDelivery.chatwoot_message_id,
                        WhatsAppInboundAudioDelivery.attempt_started_at,
                        WhatsAppInboundAudioDelivery.media_kind,
                        WhatsAppInboundAudioDelivery.refused_at,
                        WhatsAppInboundAudioDelivery.last_reason,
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
        # The WINNER's recorded type, deliberately not the one asked for: the
        # caller has to be able to see that the attempt on record is about a
        # different kind of attachment than the one it is holding.
        media_kind=_media_kind_of(existing[4]),
        refused_at=existing[5],
        last_reason=existing[6],
    )


async def find_audio_delivery(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    installation_id: str | None,
    provider_message_id: str | None,
) -> AudioDeliveryAttempt | None:
    """The attempt already on record for this wamid, settled or not.

    Read FIRST, before a conversation is opened and before any media is
    fetched, because a webhook redelivery must cost neither. What it answers:

    * a SETTLED attempt names the message and the conversation — adopt them;
    * an UNSETTLED attempt names the conversation the earlier attempt chose,
      which is the only conversation a reconciliation may look in. Re-resolving
      routing now can legitimately land somewhere else, and looking there would
      find nothing and invite a second POST;
    * ``None`` means nobody has begun this delivery, and the ordinary first
      send — conversation, media, claim, POST — may proceed.
    """
    key = _key(installation_id, provider_message_id)
    if key is None:
        return None
    installation, wamid = key

    async with session_maker() as session:
        row = (
            (
                await session.execute(
                    select(WhatsAppInboundAudioDelivery).where(
                        WhatsAppInboundAudioDelivery.chatwoot_installation_id == installation,
                        WhatsAppInboundAudioDelivery.provider_message_id == wamid,
                    )
                )
            )
            .scalars()
            .first()
        )
        return _as_attempt(row) if row is not None else None


def _media_kind_of(value: Any) -> str:
    """The recorded media type of one row, or ``"audio"``.

    The column is ``NOT NULL`` with a backfilled ``'audio'`` default, so the
    fallback is not expected to fire against a migrated database. It is still
    written down rather than assumed, because an attempt whose type could not be
    read must be reconciled as SOMETHING, and audio is the only type this table
    could hold before the column existed — so it is the one answer that cannot
    invent a delivery that never happened.
    """
    return value if isinstance(value, str) and value in MEDIA_KINDS else MEDIA_KIND_AUDIO


def _as_attempt(row: WhatsAppInboundAudioDelivery) -> AudioDeliveryAttempt:
    return AudioDeliveryAttempt(
        provider_message_id=str(row.provider_message_id),
        conversation_id=int(row.chatwoot_conversation_id),
        inbox_id=_positive_int(row.chatwoot_inbox_id),
        chatwoot_message_id=_positive_int(row.chatwoot_message_id),
        whatsapp_event_id=_positive_int(row.whatsapp_event_id),
        attempt_started_at=row.attempt_started_at,
        last_reason=row.last_reason,
        media_kind=_media_kind_of(row.media_kind),
        binds_event=bool(row.binds_event),
        refused_at=row.refused_at,
    )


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
    """Leave a diagnosable reason on one attempt.

    This is the state an operator reads when a recording did not arrive and no
    second POST was made — and also when the recording DID arrive but its event
    could not be brought in line, because that is a real, different problem.

    ``last_reason`` is diagnostic and is never evidence: what proves a delivery
    is ``chatwoot_message_id`` with ``settled_at``, which this never writes and
    never clears. A successful settle clears the reason, so a row that ends up
    delivered and reconciled ends up clean.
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
                )
                .values(last_reason=reason[:_REASON_MAX_CHARS])
            )
            return bool(result.rowcount)


async def record_media_delivery_refusal(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    installation_id: str | None,
    provider_message_id: str | None,
    conversation_id: Any,
    media_kind: str = MEDIA_KIND_AUDIO,
    inbox_id: Any = None,
    whatsapp_event_id: Any = None,
    binds_event: bool = True,
    reason: str,
    refused_at: datetime,
) -> bool:
    """Write down that one file can never be delivered. Idempotent.

    Only for a refusal that is a property of the FILE or of the payload — a
    media type this project does not accept, a size over the inbound ceiling, a
    message with no media id. Those answers do not change, so without this row
    every recovery pass fetches the metadata from Meta again to be told the same
    thing, for ever.

    Never for a transient failure. Meta answering 503, a transport error, an
    expired signed link and a conversation that could not be resolved are all
    moments; a file that failed on one of them must stay with no row at all, so
    the next pass tries again.

    ``ON CONFLICT DO NOTHING`` because a row that already exists is a stronger
    statement than this one: an attempt in flight has to be reconciled, and a
    proven delivery has already happened. Returns whether this call wrote the
    refusal.
    """
    key = _key(installation_id, provider_message_id)
    conversation = _positive_int(conversation_id)
    if key is None or conversation is None:
        return False
    if media_kind not in MEDIA_KINDS:
        logger.error("inbound_media_refusal: refusing to record an unknown media kind")
        return False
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
                        whatsapp_event_id=_positive_int(whatsapp_event_id),
                        media_kind=media_kind,
                        binds_event=bool(binds_event),
                        refused_at=refused_at,
                        last_reason=reason[:_REASON_MAX_CHARS],
                    )
                    .on_conflict_do_nothing(constraint=CLAIM_CONSTRAINT)
                    .returning(WhatsAppInboundAudioDelivery.id)
                )
            ).scalar_one_or_none()
            return inserted is not None


async def refuse_claimed_media_delivery(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    installation_id: str | None,
    provider_message_id: str | None,
    reason: str,
    refused_at: datetime,
) -> bool:
    """Turn an attempt THIS caller holds into a final refusal. Idempotent.

    The other half of :func:`record_media_delivery_refusal`, and the difference
    is only when the answer arrives. That one writes a refusal discovered before
    any claim existed — a media type this project does not accept, a size over
    the ceiling — so it inserts. This one is for a refusal discovered AFTER the
    claim was taken: the receiving side read the whole upload and rejected the
    file itself, which an insert could never record because the row is already
    there.

    Releasing the claim instead is what the code did, and it was wrong in a way
    that cost the same bytes for ever: the file was fetched from Meta in full
    and uploaded in full on every single pass, to be refused for the same
    reason every time.

    Only ever called with proof that NOTHING was created. ``chatwoot_message_id
    IS NULL`` is therefore a guard rather than a filter — a proven delivery
    outranks any refusal, and a row that already carries a refusal keeps its
    ORIGINAL reason, because the first answer is the one that explains the
    decision. Returns whether this call wrote the refusal.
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
                    WhatsAppInboundAudioDelivery.refused_at.is_(None),
                )
                .values(refused_at=refused_at, last_reason=reason[:_REASON_MAX_CHARS])
            )
            return bool(result.rowcount)


async def release_audio_delivery_claim(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    installation_id: str | None,
    provider_message_id: str | None,
) -> bool:
    """Roll an attempt back, and ONLY after a proven refusal.

    Removing the row lets a later webhook try again. Callers must establish
    that the attachment was never created before releasing the claim.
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
                    # A refusal is an outcome, not an attempt in flight: rolling
                    # it back would put the file straight back on the list of
                    # things to fetch from Meta.
                    WhatsAppInboundAudioDelivery.refused_at.is_(None),
                )
            )
            return bool(result.rowcount)


async def deliveries_needing_attention(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    installation_id: str | None,
    started_before: datetime,
    limit: int,
) -> list[AudioDeliveryAttempt]:
    """Attempts of THIS installation that a recovery pass still has work on.

    Two kinds, and the second one is the window a settle alone leaves open:

    1. **not settled** — nobody has proven what the POST created, so the
       conversation has to be read;
    2. **settled, but its event does not say so** — the POST was proven and the
       event transaction never committed the pair, or the process stopped
       between the two writes. The recording is in Chatwoot and the event still
       looks like a failure, which is what makes the next text reply lose its
       native target.

       This branch is restricted to ``binds_event`` attempts, and that is not a
       detail: an attempt that does NOT bind its event has no ids to put on that
       row, so "the event does not say so" is the permanent, correct state for
       it. Selecting it anyway made every pass re-examine a delivery that was
       already proven and report it as recovered again — a queue that never
       drained and a recovery count that never reached zero. The unsettled
       branch above is deliberately NOT restricted: a file whose POST outcome is
       unknown has to be reconciled whichever message its event represents.

    ``started_before`` keeps the pass off attempts that may be running right
    now: a claim taken a second ago is not a crashed delivery, it is a
    delivery, and reading its conversation would race the upload.

    The ORDER is the other half of being bounded. ``last_checked_at`` ascending
    with NULLs first means a row this pass examined goes to the back of the
    queue, so twenty attempts that can never be confirmed cannot hide the
    twenty-first — which the previous ordering, by age alone, did for ever.

    A settled attempt whose event already carries the pair matches neither
    branch, so the queue drains instead of growing.
    """
    installation = (installation_id or "").strip()
    if not installation or limit <= 0:
        return []

    event_still_unaware = select(WhatsAppEvent.id).where(
        WhatsAppEvent.id == WhatsAppInboundAudioDelivery.whatsapp_event_id,
        WhatsAppEvent.chatwoot_message_id.is_(None),
    )

    async with session_maker() as session:
        rows = (
            (
                await session.execute(
                    select(WhatsAppInboundAudioDelivery)
                    .where(
                        WhatsAppInboundAudioDelivery.chatwoot_installation_id == installation,
                        WhatsAppInboundAudioDelivery.attempt_started_at < started_before,
                        # A refused file is FINAL. Asking Chatwoot for a message
                        # that was never posted would answer "absent" for ever,
                        # which keeps the row in the queue and reports nothing.
                        WhatsAppInboundAudioDelivery.refused_at.is_(None),
                        or_(
                            # Unsettled: both kinds of attempt, bound or not.
                            WhatsAppInboundAudioDelivery.chatwoot_message_id.is_(None),
                            # Settled but its event is unaware: only an attempt
                            # whose ids belong on that row.
                            and_(
                                WhatsAppInboundAudioDelivery.binds_event.is_(True),
                                WhatsAppInboundAudioDelivery.whatsapp_event_id.is_not(None),
                                event_still_unaware.exists(),
                            ),
                        ),
                    )
                    .order_by(
                        WhatsAppInboundAudioDelivery.last_checked_at.asc().nullsfirst(),
                        WhatsAppInboundAudioDelivery.attempt_started_at.asc(),
                    )
                    .limit(limit)
                )
            )
            .scalars()
            .all()
        )

    return [_as_attempt(row) for row in rows]


# Which deliveries a continuation pass will still look at. Beyond this the
# media ids in the payload are of no practical use anyway, and an operator — not
# a background pass — is the right answer to a webhook this old.
_MEDIA_RECOVERY_HORIZON_HOURS = 48

# A webhook that carries an inbound video at all, asked of the payload in SQL.
#
# Public, because the ordinary claim needs exactly this question: a reservation
# nobody ever began is handed back only for the delivery shape the inbound-media
# passes exist for, never for arbitrary webhooks. A video leaf with no id is
# skipped, for the same reason it is skipped below.
PAYLOAD_CARRIES_AN_INBOUND_VIDEO = text(
    """
    EXISTS (
        SELECT 1
        FROM jsonb_path_query(
            whatsapp_events.payload,
            '$.entry[*].changes[*].value.messages[*] ? (@.type == "video")'
        ) AS video_message
        WHERE video_message ->> 'id' IS NOT NULL
    )
    """
)

# A webhook that still has an inbound video NOBODY has a row for.
#
# Decided by the payload itself, in SQL, because the registry cannot answer the
# first half: the shape this exists for is a delivery with NO row at all —
# `[text, video]` or `[STOP, video]` stopped while the clip was being fetched,
# which is exactly when nothing was recorded.
#
# The anti-join is the second half, and it is what makes the candidate list
# DRAIN: once every video in the payload has a row, the webhook stops being a
# candidate. "Has a row" rather than "is final" on purpose — an attempt whose
# POST outcome is unknown belongs to the reconciliation, so there is nothing to
# continue; and if that reconciliation later proves the POST never happened it
# DELETES the row, which puts the clip straight back on this list.
#
# A video leaf with no id is skipped rather than counted, so a malformed message
# cannot keep a finished webhook on the list until the horizon expires.
_PAYLOAD_HAS_AN_UNRECORDED_VIDEO = text(
    """
    EXISTS (
        SELECT 1
        FROM jsonb_path_query(
            whatsapp_events.payload,
            '$.entry[*].changes[*].value.messages[*] ? (@.type == "video")'
        ) AS video_message
        WHERE video_message ->> 'id' IS NOT NULL
          AND NOT EXISTS (
              SELECT 1
              FROM whatsapp_inbound_audio_deliveries recorded
              WHERE recorded.chatwoot_installation_id = :installation
                AND recorded.provider_message_id = video_message ->> 'id'
          )
    )
    """
).bindparams(bindparam("installation"))


async def events_with_inbound_video(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    installation_id: str | None,
    started_before: datetime,
    received_after: datetime,
    limit: int,
) -> list[int]:
    """Meta webhooks carrying inbound video that a continuation pass may finish.

    Deliberately NOT joined to the delivery registry, and that is the fix rather
    than a simplification. The shape a stopped worker leaves behind for
    ``[text, video]`` or ``[STOP, video]`` is an event with no registry row at
    all — the text was forwarded, the clip was still being fetched, and the
    event transaction rolled back — so a candidate list built from the registry
    could never see it. The same is true of ``[A delivered by an earlier
    webhook, new B]``, where the only row for A belongs to that other event.

    Nor is it filtered by the event's OUTCOME. A webhook whose first clip was
    proven is moved to ``processed`` by the settle pass, and a clip that failed
    on a transient Meta error has to survive that: filtering by ``processing``
    made one 503 permanent.

    What it is scoped by instead is whether a worker has BEGUN the event, and
    how long ago — ``processing_started_at``, not the age of the webhook. That
    distinction is the whole guard, and the age of the webhook could not make
    it:

    * an event still in ``received`` has not been claimed by any worker. Its
      clip is not abandoned, it is simply next, and delivering it here would put
      the file in Chatwoot ahead of the text it arrived with — and ahead of the
      message that clip quotes. NULL excludes it;
    * ``lock_next_batch`` reserves a whole batch in ONE committed transaction
      and then walks it one event at a time, so an event can be ``processing``,
      and the webhook it carries hours old, while nothing of its own has begun.
      A clock stamped at reservation time cannot tell that apart from an
      abandoned delivery — the worker holding the reservation may simply be
      busy with the event before this one, for longer than any gap — and the
      row lock cannot either: that transaction committed long ago and holds no
      lock to collide with. NULL is what says it, because the stamp is taken
      when a worker BEGINS this event;
    * ``started_before`` is then about one thing only: a delivery that began may
      still be running right now, so the youngest ones are left alone;
    * every event stored before this column existed reads NULL, so a pass
      scoped by it can never reach back and deliver a clip out of a webhook
      that was completed, for whatever reason, before inbound video existed at
      all. Raising one of those is an operator's decision.

    The rest of the bounds:

    * the payload must actually carry an inbound video, asked in SQL so an
      event without one is never read;
    * ``dedupe_key LIKE 'wa:%'`` — Meta-origin only. A Chatwoot mirror is the
      same message arriving a second time, and an operator relay is somebody
      else's pipeline;
    * ``received_after`` is the horizon past which nothing is continued at all,
      so the candidate list cannot grow without end;
    * every video in the payload having a row at all, which is what makes the
      list drain — see :data:`_PAYLOAD_HAS_AN_UNRECORDED_VIDEO`;
    * ``limit``, and the ORDER is the queue's cursor: least recently EXAMINED
      first, the ones nobody has looked at yet ahead of all of them, and the
      oldest webhook first among equals. That is the other half of being
      bounded, and the part a sort by arrival could not do. A webhook can stay a
      candidate for the whole window without any clip of it ever being fetched —
      one whose clip the ingress refused does exactly that, and so does one
      whose file Meta keeps answering 503 for — so with any fixed order, ``limit``
      of them fill every page and a clip that could have been delivered waits
      until its window expires. Oldest-first and newest-first each starve the
      other end; a bigger ``limit`` only moves the number. The cursor
      (:func:`touch_event_media_recovery_checked`, written for every candidate a
      pass took) rotates them instead, so every candidate reaches the front
      within a bounded number of passes.

    One honest limit: SQL cannot see the per-message ROUTE verdict, which lives
    in the receipts. A webhook carrying a clip the ingress refused therefore
    stays a candidate until the horizon passes, and each pass loads it, filters
    that clip out and does nothing — no media is ever fetched for it. Bounded,
    rotated so it cannot starve anything, and cheaper than teaching this query a
    join it would have to keep in step with the routing rules.
    """
    if limit <= 0:
        return []
    installation = (installation_id or "").strip()
    if not installation:
        return []

    async with session_maker() as session:
        rows = (
            await session.execute(
                select(WhatsAppEvent.id)
                .where(
                    WhatsAppEvent.dedupe_key.like("wa:%"),
                    # Begun by a worker, and long enough ago that no live
                    # worker is still on its way to it. One comparison says
                    # both: an event nobody has begun reads NULL, and a NULL
                    # comparison is not TRUE, so it is excluded here without a
                    # clause of its own. `status` is checked as well, and not as
                    # a substitute: an event re-queued for the ordinary handler
                    # keeps the timestamp of the run that was interrupted, and
                    # it is waiting for that handler again.
                    WhatsAppEvent.processing_started_at < started_before,
                    WhatsAppEvent.status != "received",
                    WhatsAppEvent.received_at >= received_after,
                    _PAYLOAD_HAS_AN_UNRECORDED_VIDEO,
                )
                .order_by(
                    WhatsAppEvent.media_recovery_checked_at.asc().nullsfirst(),
                    WhatsAppEvent.received_at.asc(),
                    WhatsAppEvent.id.asc(),
                )
                .limit(limit),
                {"installation": installation},
            )
        ).all()

    return [int(row[0]) for row in rows]


async def touch_audio_delivery_checked(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    installation_id: str | None,
    provider_message_id: str | None,
    checked_at: datetime,
) -> None:
    """Move one attempt to the back of the recovery queue.

    Written for EVERY attempt a pass examines, whatever the outcome, and in a
    transaction of its own — including for the ones it could not settle, which
    is the point: an attempt nobody will ever be able to confirm must not be
    able to starve the rest of the queue.
    """
    key = _key(installation_id, provider_message_id)
    if key is None:
        return
    installation, wamid = key

    async with session_maker() as session:
        async with session.begin():
            await session.execute(
                update(WhatsAppInboundAudioDelivery)
                .where(
                    WhatsAppInboundAudioDelivery.chatwoot_installation_id == installation,
                    WhatsAppInboundAudioDelivery.provider_message_id == wamid,
                )
                .values(last_checked_at=checked_at)
            )


async def touch_event_media_recovery_checked(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    event_id: int,
    checked_at: datetime,
) -> None:
    """Move one WEBHOOK to the back of the continuation's candidate queue.

    The same discipline :func:`touch_audio_delivery_checked` applies to one
    attempt, applied to the list of candidate webhooks, and for a sharper
    reason: a candidate here can stay a candidate for the whole recovery window
    without anything ever being fetched for it. A webhook whose clip the ingress
    refused does exactly that — SQL cannot see the per-message route verdict —
    and so does one whose file Meta keeps answering 503 for. Twenty of those
    filled every page, and the clip that could have been delivered waited until
    its window expired.

    Written for EVERY candidate a pass took, whatever came of it, and in a
    transaction of its own: a pass that dies on one webhook must not leave the
    queue exactly as it found it, and an examination that concluded nothing is
    still an examination.

    And NEVER waited for. The row is taken with ``FOR UPDATE SKIP LOCKED``,
    exactly as the pass takes it to work on, because the two decisions are one:
    a row another transaction holds is not this pass's to examine, and a plain
    UPDATE of it would queue behind that holder with no deadline of its own —
    inside a pass that runs before the ordinary batch, so one held row stopped
    every later clip and every new webhook until the holder committed. A row
    nobody could read was not examined; it keeps its place at the front of the
    next page, which is where an unexamined candidate belongs.
    """
    async with session_maker() as session:
        async with session.begin():
            mine = (
                await session.execute(
                    select(WhatsAppEvent.id).where(WhatsAppEvent.id == event_id).with_for_update(skip_locked=True)
                )
            ).scalar_one_or_none()
            if mine is None:
                # Held by somebody else, or gone. Nothing to record either way.
                return
            await session.execute(
                update(WhatsAppEvent).where(WhatsAppEvent.id == event_id).values(media_recovery_checked_at=checked_at)
            )


@dataclass(frozen=True)
class SettledMediaDelivery:
    """One PROVEN inbound media delivery, as the reply-context lookups see it.

    Only settled attempts are returned: an attempt nobody has proven says
    nothing about which Chatwoot message a wamid became, and quoting it would
    point an operator at a message that may not exist.
    """

    provider_message_id: str
    conversation_id: int
    chatwoot_message_id: int
    whatsapp_event_id: int | None
    media_kind: str


def _as_settled(row: WhatsAppInboundAudioDelivery) -> SettledMediaDelivery | None:
    message_id = _positive_int(row.chatwoot_message_id)
    conversation_id = _positive_int(row.chatwoot_conversation_id)
    if message_id is None or conversation_id is None:
        return None
    return SettledMediaDelivery(
        provider_message_id=str(row.provider_message_id),
        conversation_id=conversation_id,
        chatwoot_message_id=message_id,
        whatsapp_event_id=_positive_int(row.whatsapp_event_id),
        media_kind=_media_kind_of(row.media_kind),
    )


async def settled_deliveries_for_wamid(
    session: AsyncSession,
    *,
    installation_id: str | None,
    provider_message_id: str | None,
) -> list[SettledMediaDelivery]:
    """Proven deliveries of ONE wamid in this installation.

    Read in the CALLER's session on purpose, unlike every write above: this is a
    plain SELECT with no lock and no transaction of its own, asked while the
    event transaction is open, and it has to see what that transaction has
    already written — the delivery of the clip two messages earlier in the same
    webhook.

    Returns a list rather than one row so the caller can apply its own
    ambiguity rule instead of being handed a choice made by row order.
    """
    key = _key(installation_id, provider_message_id)
    if key is None:
        return []
    installation, wamid = key

    rows = (
        (
            await session.execute(
                select(WhatsAppInboundAudioDelivery).where(
                    WhatsAppInboundAudioDelivery.chatwoot_installation_id == installation,
                    WhatsAppInboundAudioDelivery.provider_message_id == wamid,
                    WhatsAppInboundAudioDelivery.chatwoot_message_id.is_not(None),
                )
            )
        )
        .scalars()
        .all()
    )
    return [settled for settled in (_as_settled(row) for row in rows) if settled is not None]


async def settled_deliveries_for_chatwoot_message(
    session: AsyncSession,
    *,
    installation_id: str | None,
    chatwoot_message_id: Any,
    conversation_id: Any,
) -> list[SettledMediaDelivery]:
    """Proven deliveries that became ONE Chatwoot message in one conversation.

    The other direction of the same question: an operator replied to a message
    in Chatwoot, and the wamid that message came from decides what Meta context
    the answer carries. Scoped to the conversation as well as the message id,
    because a message id alone is only meaningful inside the installation and
    account this row was written for.
    """
    installation = (installation_id or "").strip()
    message_id = _positive_int(chatwoot_message_id)
    conversation = _positive_int(conversation_id)
    if not installation or message_id is None or conversation is None:
        return []

    rows = (
        (
            await session.execute(
                select(WhatsAppInboundAudioDelivery).where(
                    WhatsAppInboundAudioDelivery.chatwoot_installation_id == installation,
                    WhatsAppInboundAudioDelivery.chatwoot_message_id == message_id,
                    WhatsAppInboundAudioDelivery.chatwoot_conversation_id == conversation,
                )
            )
        )
        .scalars()
        .all()
    )
    return [settled for settled in (_as_settled(row) for row in rows) if settled is not None]


__all__ = [
    "_MEDIA_RECOVERY_HORIZON_HOURS",
    "MEDIA_KINDS",
    "MEDIA_KIND_AUDIO",
    "MEDIA_KIND_VIDEO",
    "AudioDeliveryAttempt",
    "AudioDeliveryClaim",
    "SettledMediaDelivery",
    "claim_audio_delivery",
    "deliveries_needing_attention",
    "events_with_inbound_video",
    "find_audio_delivery",
    "record_audio_delivery_reason",
    "record_media_delivery_refusal",
    "release_audio_delivery_claim",
    "settle_audio_delivery",
    "settled_deliveries_for_chatwoot_message",
    "settled_deliveries_for_wamid",
    "touch_audio_delivery_checked",
]
