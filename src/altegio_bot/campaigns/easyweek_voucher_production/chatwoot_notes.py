"""Private Chatwoot context for the messages this workflow sent (§48.4).

The problem it solves
---------------------
A voucher message is sent by :class:`VoucherDeliveryClient` straight to Meta, so
it has no Chatwoot message of its own. An administrator opening the customer's
conversation sees the customer's replies and nothing about the offer they are
replying to. This posts that context as a PRIVATE note — agent-visible, never
delivered, never a second message to the customer.

What is in the note, and what is deliberately not
-------------------------------------------------
In: which mailing (by reference), which kind of message, when Meta accepted it,
and the approved text as the customer received it with the voucher code replaced
by a clearly labelled placeholder. Not in, anywhere, ever: the real code, a raw
provider payload, or a rendered body carrying a code. The body is composed HERE
from the repository's own approved contract at post time and is never stored or
logged.

Why the state is a row
----------------------
Because "did an administrator see this?" has to survive a Chatwoot outage, a
restart and a reprocess. One row per proven Meta acceptance, created by the side
that proved it, keyed on the exact Meta message id — which is what makes a
second pass over the same acceptance find the row instead of posting a second
note.

Why a failure is never a retry of the send
------------------------------------------
Nothing in here can replay a Meta POST, a CREATE or a PAY: it has no transport
for any of them. A Chatwoot problem moves this row to ``failed`` or ``unknown``
and leaves the send exactly as successful as it was.

Why ``unknown`` is not reposted
-------------------------------
The exact Chatwoot scope and conversation are saved before POST. From that
point, a lost response or worker exit permits only readback of that same
conversation. The registry and bounded history scan can prove existence,
but a miss cannot prove absence and never causes a repost.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Callable, Final

from sqlalchemy import case, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import ProgrammingError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from altegio_bot.chatwoot_client import (
    OUTBOUND_MIRROR_MESSAGE_KIND,
    ChatwootClient,
    build_chatwoot_scope_id,
    outbound_mirror_content_attributes,
)
from altegio_bot.chatwoot_mirror_registry import find_recorded_mirror_message_id, record_outbound_mirror
from altegio_bot.easyweek_log_redaction import redact_easyweek_url_logging
from altegio_bot.models.models import (
    PROVIDER_EASYWEEK,
    VOUCHER_NOTE_FAILED,
    VOUCHER_NOTE_KIND_FOLLOWUP,
    VOUCHER_NOTE_KIND_PRIMARY,
    VOUCHER_NOTE_PENDING,
    VOUCHER_NOTE_POSTED,
    VOUCHER_NOTE_UNKNOWN,
    CampaignRecipient,
    EasyWeekVoucherChatwootNote,
    EasyWeekVoucherFollowupSend,
    EasyWeekVoucherMailingWorkflow,
    EasyWeekVoucherProductionBatchAttempt,
    EasyWeekVoucherProductionBatchItem,
)
from altegio_bot.settings import settings
from altegio_bot.utils import utcnow
from altegio_bot.webhooks.common import (
    parse_chatwoot_inbox_company_map,
    resolve_chatwoot_tenant_inbox,
)
from altegio_bot.whatsapp_consent import normalize_wa_address, recipient_route_digest

logger = logging.getLogger(__name__)

# What the note prints where the real code is. The same sentinel the Ops preview
# uses, and deliberately not a plausible code: an administrator must not be able
# to read it out to a customer, and a screenshot has to make it obvious that no
# code was revealed.
VOUCHER_CODE_PLACEHOLDER: Final = "XXXX-XXXX-XXXX"

# How long one executor may hold a row before a sweep calls the lease lapsed.
LEASE: Final = timedelta(minutes=5)

# A temporary outage must not exhaust recovery before the route returns.
# Each unsuccessful claim schedules the next one, with bounded backoff.
_RETRY_BASE_SECONDS: Final = 30
_RETRY_MAX_SECONDS: Final = 3600

# PostgreSQL's "undefined table". The one database error this module answers
# with "no copy is owed", because it is the one that PROVES it.
_UNDEFINED_TABLE: Final = "42P01"

REASON_NOT_CONFIGURED: Final = "chatwoot_not_configured"
REASON_ROUTE_UNRESOLVED: Final = "chatwoot_route_unresolved"
REASON_RECIPIENT_UNRESOLVED: Final = "voucher_note_recipient_unresolved"
REASON_POST_AMBIGUOUS: Final = "chatwoot_post_ambiguous"


def mailing_reference(*, batch_id: int | None, campaign_run_id: int | None) -> str:
    """How an administrator names this mailing. Stable and free of identities."""
    if batch_id is not None:
        return f"Рассылка #{int(batch_id)}"
    return f"Preview #{int(campaign_run_id or 0)}"


def configuration_blocker() -> str | None:
    """Why a copy could not be posted at all, read from configuration only.

    §48.4 wants a configuration problem visible BEFORE a launch, so the Ops page
    calls this and shows the reason beside the launch summary instead of letting
    an operator discover afterwards that nothing was mirrored.
    """
    if not settings.chatwoot_enabled:
        return REASON_NOT_CONFIGURED
    if not settings.chatwoot_base_url.strip() or not settings.chatwoot_api_token.strip():
        return REASON_NOT_CONFIGURED
    try:
        scope = build_chatwoot_scope_id(
            settings.chatwoot_base_url, settings.chatwoot_account_id, settings.chatwoot_installation_generation
        )
    except ValueError:
        scope = None
    if scope is None:
        return REASON_NOT_CONFIGURED
    _, routing_error = _inbox_for(_company_id())
    return routing_error


def _inbox_for(company_id: int) -> tuple[int, str | None]:
    inbox, routing_error = resolve_chatwoot_tenant_inbox(
        parse_chatwoot_inbox_company_map(settings.chatwoot_inbox_company_map),
        PROVIDER_EASYWEEK,
        company_id,
    )
    # An unconfigured map uses the existing single-inbox route.
    effective = settings.chatwoot_inbox_id if inbox is None else inbox
    return effective, routing_error or (REASON_ROUTE_UNRESOLVED if effective <= 0 else None)


async def _workflow_for_batch(session: AsyncSession, *, batch_id: int) -> int | None:
    """Which chain owns this batch, if any. The scope gate of this whole module.

    §48.4 covers the messages of the NEW workflow and their follow-ups. A
    historical batch therefore gets no note and no row: there is nothing to
    enqueue, which is also why no old mailing is retro-fitted with anything.
    """
    return await session.scalar(
        select(EasyWeekVoucherMailingWorkflow.id).where(EasyWeekVoucherMailingWorkflow.batch_id == batch_id)
    )


async def enqueue_primary_locked(
    session: AsyncSession,
    *,
    batch_id: int,
    slot: int,
    campaign_run_id: int,
    provider_message_id: str,
    accepted_at: datetime,
) -> bool:
    """Save the copy intent in the same transaction as primary acceptance."""
    try:
        async with session.begin_nested():
            workflow_id = await _workflow_for_batch(session, batch_id=batch_id)
            if workflow_id is None:
                return False
            await session.execute(
                pg_insert(EasyWeekVoucherChatwootNote)
                .values(
                    provider=PROVIDER_EASYWEEK,
                    company_id=_company_id(),
                    message_kind=VOUCHER_NOTE_KIND_PRIMARY,
                    mailing_reference=mailing_reference(batch_id=batch_id, campaign_run_id=campaign_run_id),
                    source_batch_id=batch_id,
                    source_slot=slot,
                    workflow_id=int(workflow_id),
                    provider_message_id=provider_message_id,
                    accepted_at=accepted_at,
                    status=VOUCHER_NOTE_PENDING,
                    attempts=0,
                )
                .on_conflict_do_nothing(constraint="uq_ew_voucher_note_kind_message")
            )
    except ProgrammingError as error:
        if getattr(getattr(error, "orig", None), "sqlstate", None) == _UNDEFINED_TABLE:
            return False
        raise
    return True


def _company_id() -> int:
    from altegio_bot.campaigns.easyweek_voucher_production.identity import KARLSRUHE_COMPANY_ID

    return KARLSRUHE_COMPANY_ID


async def enqueue_followup_locked(
    session: AsyncSession,
    *,
    send_row: EasyWeekVoucherFollowupSend,
    provider_message_id: str,
    accepted_at: datetime,
) -> bool:
    """Same, for one accepted follow-up, inside the caller's transaction.

    Written in the transaction that records the acceptance, so the copy state
    and the proven acceptance commit together: there is no moment in which a
    follow-up was accepted and nothing knows a note is owed.
    """
    identifier = (provider_message_id or "").strip()
    if not identifier:
        return False
    # Inside a SAVEPOINT, so that a schema predating §48 — which the existing
    # migration suites deliberately drive this path against — rolls back only
    # this read and write and leaves the caller's transaction, which is about to
    # record a real send, exactly as it was. ``UndefinedTable`` is the one error
    # answered with "no copy is owed", and it proves it: a relation that is not
    # there can hold neither a chain nor a copy state.
    try:
        async with session.begin_nested():
            return await _enqueue_followup_inner(
                session,
                send_row=send_row,
                identifier=identifier,
                accepted_at=accepted_at,
            )
    except ProgrammingError as error:
        if getattr(getattr(error, "orig", None), "sqlstate", None) == _UNDEFINED_TABLE:
            return False
        raise


async def _enqueue_followup_inner(
    session: AsyncSession,
    *,
    send_row: EasyWeekVoucherFollowupSend,
    identifier: str,
    accepted_at: datetime,
) -> bool:
    workflow_id = await _workflow_for_batch(session, batch_id=int(send_row.source_batch_id))
    if workflow_id is None:
        return False
    await session.execute(
        pg_insert(EasyWeekVoucherChatwootNote)
        .values(
            provider=PROVIDER_EASYWEEK,
            company_id=_company_id(),
            message_kind=VOUCHER_NOTE_KIND_FOLLOWUP,
            mailing_reference=mailing_reference(batch_id=int(send_row.source_batch_id), campaign_run_id=None),
            source_batch_id=int(send_row.source_batch_id),
            source_slot=int(send_row.source_slot),
            followup_send_id=int(send_row.id),
            workflow_id=int(workflow_id),
            provider_message_id=identifier,
            accepted_at=accepted_at,
            status=VOUCHER_NOTE_PENDING,
            attempts=0,
        )
        .on_conflict_do_nothing(constraint="uq_ew_voucher_note_kind_message")
    )
    return True


@dataclass(frozen=True)
class ClaimedNote:
    """One claimed copy row, detached from its session.

    A plain value rather than the ORM object: the claim commits, which expires
    every instance still attached to that session, and the posting path below
    then reads these fields long after. Carrying a snapshot makes that explicit
    instead of depending on when attributes happen to be loaded.
    """

    id: int
    company_id: int
    message_kind: str
    mailing_reference: str
    source_batch_id: int | None
    source_slot: int | None
    followup_send_id: int | None
    provider_message_id: str
    accepted_at: datetime
    status: str
    attempts: int
    lease_owner: str | None = None
    scope_id: str | None = None
    conversation_id: int | None = None
    inbox_id: int | None = None


@dataclass(frozen=True)
class CopyCounts:
    """How the copies of one mailing stand, for Ops to show beside delivery."""

    pending: int = 0
    posted: int = 0
    failed: int = 0
    unknown: int = 0

    @property
    def total(self) -> int:
        return self.pending + self.posted + self.failed + self.unknown

    def as_safe_dict(self) -> dict[str, Any]:
        return {
            "chatwoot_copy_total": self.total,
            "chatwoot_copy_pending": self.pending,
            "chatwoot_copy_posted": self.posted,
            "chatwoot_copy_failed": self.failed,
            # The honest middle state: Chatwoot may or may not hold the note and
            # nothing here will post a second one to find out.
            "chatwoot_copy_unknown": self.unknown,
        }


async def counts_for_batch(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    batch_id: int,
) -> CopyCounts:
    """Copy state of one mailing. Reported SEPARATELY from delivery (§48.4)."""
    try:
        async with session_maker() as session:
            rows = (
                await session.execute(
                    select(EasyWeekVoucherChatwootNote.status).where(
                        EasyWeekVoucherChatwootNote.source_batch_id == batch_id
                    )
                )
            ).scalars()
            tally = {VOUCHER_NOTE_PENDING: 0, VOUCHER_NOTE_POSTED: 0, VOUCHER_NOTE_FAILED: 0, VOUCHER_NOTE_UNKNOWN: 0}
            for status in rows:
                tally[str(status)] = tally.get(str(status), 0) + 1
    except SQLAlchemyError:
        return CopyCounts()
    return CopyCounts(
        pending=tally[VOUCHER_NOTE_PENDING],
        posted=tally[VOUCHER_NOTE_POSTED],
        failed=tally[VOUCHER_NOTE_FAILED],
        unknown=tally[VOUCHER_NOTE_UNKNOWN],
    )


@dataclass(frozen=True)
class _Recipient:
    phone_e164: str
    display_name: str


async def _recipient_of(session: AsyncSession, row: ClaimedNote) -> _Recipient | None:
    """Where this note goes, resolved from rows this phase already has.

    Deliberately NOT stored on the copy row. The phone and the name are already
    on the preview row the slot was frozen from, so duplicating them into a new
    table would add a second place for a customer's details to live for no gain.
    """
    if row.message_kind == VOUCHER_NOTE_KIND_FOLLOWUP:
        Send = EasyWeekVoucherFollowupSend
        binding = select(Send.campaign_recipient_id, Send.recipient_digest).where(
            Send.id == row.followup_send_id,
            Send.source_batch_id == row.source_batch_id,
            Send.source_slot == row.source_slot,
            Send.provider_message_id == row.provider_message_id,
        )
    else:
        Item = EasyWeekVoucherProductionBatchItem
        Attempt = EasyWeekVoucherProductionBatchAttempt
        binding = (
            select(Item.campaign_recipient_id, Attempt.recipient_digest)
            .join(Attempt, Attempt.intent_uuid == Item.outbound_intent_uuid)
            .where(
                Item.batch_id == row.source_batch_id,
                Item.slot == row.source_slot,
                Item.provider_message_id == row.provider_message_id,
                Attempt.item_id == Item.id,
                Attempt.provider_message_id == row.provider_message_id,
            )
        )
    proven = (await session.execute(binding)).one_or_none()
    if proven is None or proven.recipient_digest is None:
        return None
    found = (
        await session.execute(
            select(CampaignRecipient.phone_e164, CampaignRecipient.display_name).where(
                CampaignRecipient.id == proven.campaign_recipient_id
            )
        )
    ).first()
    if found is None:
        return None
    phone = normalize_wa_address(found[0])
    if phone is None or recipient_route_digest(phone) != proven.recipient_digest:
        return None
    return _Recipient(phone_e164=phone, display_name=(found[1] or "").strip())


def note_body(row: ClaimedNote, *, client_name: str) -> str:
    """The note an administrator reads. Composed here, never stored.

    The customer's own approved text is included so the administrator sees the
    offer the customer is replying to — with the code replaced by a labelled
    placeholder, which is the one substitution §48.4 requires.
    """
    from altegio_bot.campaigns.easyweek_voucher_followup.followup_template_contract import FOLLOWUP_TEMPLATE_BODY
    from altegio_bot.campaigns.easyweek_voucher_production import template_contract
    from altegio_bot.easyweek_locations import configured_easyweek_locations
    from altegio_bot.easyweek_voucher_production_contract import NEW_MAILING_SCHEMA_VERSION, new_mailing_contract

    message = template_contract.for_schema(NEW_MAILING_SCHEMA_VERSION)
    contract = new_mailing_contract()
    registry = configured_easyweek_locations()
    location = registry.locations.get(_company_id()) if registry.ready else None
    booking_link = (location.booking_page_url or "").strip() if location is not None else ""
    if row.message_kind == VOUCHER_NOTE_KIND_FOLLOWUP:
        kind = "Повторное сообщение (follow-up)"
        body = FOLLOWUP_TEMPLATE_BODY.format(client_name=client_name or "—", booking_link=booking_link or "—")
        code_note = "Повторное сообщение не содержит кода ваучера.\n"
    else:
        kind = "Первичное сообщение ваучерной рассылки"
        body = message.VOUCHER_TEMPLATE_BODY.format(
            client_name=client_name or "—",
            voucher_code=VOUCHER_CODE_PLACEHOLDER,
            booking_link=booking_link or "—",
        )
        code_note = f"Код ваучера в этой заметке скрыт: {VOUCHER_CODE_PLACEHOLDER}\n"
    accepted = row.accepted_at.isoformat() if row.accepted_at is not None else "—"
    nominal = f"{contract.face_value_minor / 100:.2f} EUR"
    return (
        f"🎁 {kind}\n"
        f"{row.mailing_reference}, позиция {row.source_slot}\n"
        f"Принято Meta: {accepted}\n"
        f"Предложение: подарочный сертификат на {nominal}, одноразовый, "
        "срок — один календарный месяц с активации.\n"
        f"{code_note}"
        "Это служебная заметка. Клиенту она не отправлена.\n"
        "---\n"
        f"{body}"
    )


def _client_for(
    company_id: int, factory: Callable[[int | None], ChatwootClient]
) -> tuple[ChatwootClient | None, str | None, int | None]:
    """The Chatwoot client this note's conversation belongs to, or a reason.

    The existing routing helpers, unchanged, including the documented
    unconfigured-map fallback: an empty map means the legacy global inbox, which
    is what the deployed installation currently uses. No new inbox architecture
    (§48.4).
    """
    inbox_id, routing_error = _inbox_for(company_id)
    if routing_error is not None:
        return None, routing_error, None
    try:
        return factory(inbox_id), None, inbox_id
    except Exception:  # noqa: BLE001 - a client that cannot be built is a reason, not a crash
        return None, "chatwoot_client_init_failed", inbox_id


def _default_factory(inbox_id: int | None) -> ChatwootClient:
    # Contact search URLs carry the recipient's phone number.
    redact_easyweek_url_logging()
    return ChatwootClient(inbox_id=inbox_id, strict_note_routing=True)


async def _claim(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    owner: str,
    now: datetime,
) -> ClaimedNote | None:
    """Take one row of work, or answer ``None``.

    ``FOR UPDATE SKIP LOCKED`` and a lease issue a numbered claim. The POST
    boundary records its intent under that claim before Chatwoot sees a request.
    """
    async with session_maker() as session:
        async with session.begin():
            row = (
                await session.execute(
                    select(EasyWeekVoucherChatwootNote)
                    .where(
                        EasyWeekVoucherChatwootNote.status.in_(
                            [VOUCHER_NOTE_PENDING, VOUCHER_NOTE_FAILED, VOUCHER_NOTE_UNKNOWN]
                        ),
                        (EasyWeekVoucherChatwootNote.next_attempt_at.is_(None))
                        | (EasyWeekVoucherChatwootNote.next_attempt_at <= now),
                        (EasyWeekVoucherChatwootNote.lease_expires_at.is_(None))
                        | (EasyWeekVoucherChatwootNote.lease_expires_at <= now),
                    )
                    # A note that still OWES a post comes before one that only
                    # needs re-asking whether it is already there. Ordered by id
                    # alone, an old ``unknown`` row kept its place at the head of
                    # the queue every time its backoff elapsed, and a message
                    # accepted since then waited behind a reconcile that cannot
                    # post anything. The reconciles still run — they run whenever
                    # nothing is owed a first attempt.
                    .order_by(
                        case((EasyWeekVoucherChatwootNote.status == VOUCHER_NOTE_UNKNOWN, 1), else_=0),
                        EasyWeekVoucherChatwootNote.id.asc(),
                    )
                    .limit(1)
                    .with_for_update(skip_locked=True)
                )
            ).scalar_one_or_none()
            if row is None:
                return None
            row.lease_owner = owner
            row.lease_expires_at = now + LEASE
            row.attempts = int(row.attempts or 0) + 1
            row.updated_at = now
            await session.flush()
            return ClaimedNote(
                id=int(row.id),
                company_id=int(row.company_id),
                message_kind=str(row.message_kind),
                mailing_reference=str(row.mailing_reference),
                source_batch_id=int(row.source_batch_id) if row.source_batch_id is not None else None,
                source_slot=int(row.source_slot) if row.source_slot is not None else None,
                followup_send_id=int(row.followup_send_id) if row.followup_send_id is not None else None,
                provider_message_id=str(row.provider_message_id),
                accepted_at=row.accepted_at,
                status=str(row.status),
                attempts=int(row.attempts),
                lease_owner=owner,
                scope_id=row.chatwoot_scope_id,
                conversation_id=row.chatwoot_conversation_id,
                inbox_id=row.chatwoot_inbox_id,
            )


async def _locked_claim(session: AsyncSession, note: ClaimedNote) -> EasyWeekVoucherChatwootNote | None:
    return await session.scalar(
        select(EasyWeekVoucherChatwootNote)
        .where(
            EasyWeekVoucherChatwootNote.id == note.id,
            EasyWeekVoucherChatwootNote.lease_owner == note.lease_owner,
            EasyWeekVoucherChatwootNote.attempts == note.attempts,
        )
        .with_for_update()
    )


async def _arm_post(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    note: ClaimedNote,
    scope_id: str,
    inbox_id: int,
    conversation_id: int,
    now: datetime,
) -> bool:
    """Persist possible external effect before allowing exactly one note POST."""
    async with session_maker.begin() as session:
        row = await _locked_claim(session, note)
        if (
            row is None
            or row.status not in (VOUCHER_NOTE_PENDING, VOUCHER_NOTE_FAILED)
            or row.lease_expires_at is None
            or row.lease_expires_at <= now
        ):
            return False
        row.status = VOUCHER_NOTE_UNKNOWN
        row.last_reason = REASON_POST_AMBIGUOUS
        row.chatwoot_scope_id = scope_id
        row.chatwoot_route = "tenant"
        row.chatwoot_inbox_id = inbox_id
        row.chatwoot_conversation_id = conversation_id
        row.updated_at = now
        return True


async def _settle(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    note: ClaimedNote,
    reason: str | None,
    now: datetime,
    message_id: int | None = None,
) -> str:
    async with session_maker.begin() as session:
        row = await _locked_claim(session, note)
        if row is None or row.status == VOUCHER_NOTE_POSTED:
            return "superseded"

        if message_id is not None:
            stored = await record_outbound_mirror(
                session,
                chatwoot_scope_id=row.chatwoot_scope_id,
                provider_message_id=note.provider_message_id,
                chatwoot_message_id=message_id,
                chatwoot_conversation_id=row.chatwoot_conversation_id,
                marker_version=OUTBOUND_MIRROR_MESSAGE_KIND,
                chatwoot_route="tenant",
                chatwoot_inbox_id=row.chatwoot_inbox_id,
                tenant_provider=PROVIDER_EASYWEEK,
                company_id=note.company_id,
            )
            # A conflicting registry row is not proof of this note's link.
            linked = stored and message_id == await find_recorded_mirror_message_id(
                session,
                chatwoot_scope_id=row.chatwoot_scope_id,
                provider_message_id=note.provider_message_id,
                chatwoot_conversation_id=row.chatwoot_conversation_id,
                marker_version=OUTBOUND_MIRROR_MESSAGE_KIND,
            )
            if linked:
                row.status = VOUCHER_NOTE_POSTED
                row.chatwoot_message_id = message_id
            else:
                reason = REASON_POST_AMBIGUOUS

        if row.status == VOUCHER_NOTE_POSTED:
            result = "posted"
        elif row.status == VOUCHER_NOTE_UNKNOWN:
            # A config or readback error cannot negate the original POST.
            result = "unknown"
        else:
            row.status = VOUCHER_NOTE_FAILED
            result = "refused"
        row.last_reason = reason
        row.lease_owner = None
        row.lease_expires_at = None
        if result == "posted":
            row.next_attempt_at = None
        else:
            delay = min(_RETRY_BASE_SECONDS * 2 ** min(note.attempts - 1, 7), _RETRY_MAX_SECONDS)
            row.next_attempt_at = now + timedelta(seconds=delay)
        row.updated_at = now
        return result


async def process_once(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    owner: str,
    client_factory: Callable[[int | None], ChatwootClient] | None = None,
    now: datetime | None = None,
) -> str | None:
    """Post or reconcile at most one copy, independent of voucher delivery."""
    moment = now or utcnow()
    try:
        row = await _claim(session_maker, owner=owner, now=moment)
        if row is None:
            return None
        blocker = configuration_blocker()
        if blocker is not None:
            return await _settle(session_maker, note=row, reason=blocker, now=moment)
        client, routing_error, inbox_id = _client_for(row.company_id, client_factory or _default_factory)
        if client is None or not inbox_id:
            return await _settle(session_maker, note=row, reason=routing_error or REASON_ROUTE_UNRESOLVED, now=moment)
        try:
            if not client.scope_id:
                return await _settle(session_maker, note=row, reason=REASON_NOT_CONFIGURED, now=moment)
            if row.status == VOUCHER_NOTE_UNKNOWN:
                return await _reconcile(session_maker, row=row, client=client, inbox_id=inbox_id, now=now)
            return await _post(session_maker, row=row, client=client, inbox_id=inbox_id, now=now)
        finally:
            try:
                await client.aclose()
            except Exception as exc:  # noqa: BLE001 - closing must not log transport details
                logger.warning("voucher Chatwoot connection close failed error=%s", type(exc).__name__)
    except SQLAlchemyError as exc:
        # Preserve a committed POST intent even if recording the outcome fails.
        logger.warning("voucher Chatwoot copy storage unavailable error=%s", type(exc).__name__)
        return None


async def _post(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    row: ClaimedNote,
    client: ChatwootClient,
    inbox_id: int,
    now: datetime | None,
) -> str:
    async with session_maker() as session:
        recipient = await _recipient_of(session, row)
    if recipient is None:
        return await _settle(session_maker, note=row, reason=REASON_RECIPIENT_UNRESOLVED, now=now or utcnow())
    try:
        contact_id = await client.get_or_create_contact(recipient.phone_e164)
        conversation_id = await client.get_or_create_conversation(contact_id)
        body = note_body(row, client_name=recipient.display_name)
    except Exception as exc:  # noqa: BLE001 - no note POST has started
        logger.warning("voucher Chatwoot conversation unavailable error=%s", type(exc).__name__)
        return await _settle(session_maker, note=row, reason=REASON_ROUTE_UNRESOLVED, now=now or utcnow())

    scope_id = client.scope_id
    if not scope_id or type(conversation_id) is not int or conversation_id <= 0:
        return await _settle(session_maker, note=row, reason=REASON_ROUTE_UNRESOLVED, now=now or utcnow())
    if not await _arm_post(
        session_maker,
        note=row,
        scope_id=scope_id,
        inbox_id=inbox_id,
        conversation_id=conversation_id,
        now=now or utcnow(),
    ):
        return "superseded"

    try:
        message_id = await client.send_message(
            conversation_id,
            body,
            message_type="outgoing",
            private=True,
            content_attributes=outbound_mirror_content_attributes(row.provider_message_id),
            log_response_body=False,
        )
    except Exception as exc:  # noqa: BLE001 - a response error cannot disprove the POST
        logger.warning("voucher Chatwoot copy unconfirmed error=%s", type(exc).__name__)
        message_id = None
    if type(message_id) is not int or message_id <= 0:
        return await _settle(session_maker, note=row, reason=REASON_POST_AMBIGUOUS, now=now or utcnow())
    return await _settle(session_maker, note=row, reason=None, now=now or utcnow(), message_id=message_id)


async def _reconcile(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    row: ClaimedNote,
    client: ChatwootClient,
    inbox_id: int,
    now: datetime | None,
) -> str:
    """Read the exact pinned conversation. Never create/reopen a conversation."""
    if not row.scope_id or row.scope_id != client.scope_id or row.inbox_id != inbox_id or not row.conversation_id:
        return await _settle(session_maker, note=row, reason=REASON_ROUTE_UNRESOLVED, now=now or utcnow())

    async with session_maker() as session:
        found = await find_recorded_mirror_message_id(
            session,
            chatwoot_scope_id=row.scope_id,
            provider_message_id=row.provider_message_id,
            chatwoot_conversation_id=row.conversation_id,
            marker_version=OUTBOUND_MIRROR_MESSAGE_KIND,
        )
    if found is None:
        try:
            found = await client.find_outbound_mirror_note(row.conversation_id, row.provider_message_id)
        except Exception as exc:  # noqa: BLE001 - keep the durable unknown state
            logger.warning("voucher Chatwoot copy readback failed error=%s", type(exc).__name__)
    return await _settle(
        session_maker, note=row, reason=None if found else REASON_POST_AMBIGUOUS, now=now or utcnow(), message_id=found
    )


__all__ = [
    "LEASE",
    "ClaimedNote",
    "REASON_NOT_CONFIGURED",
    "REASON_POST_AMBIGUOUS",
    "REASON_RECIPIENT_UNRESOLVED",
    "REASON_ROUTE_UNRESOLVED",
    "VOUCHER_CODE_PLACEHOLDER",
    "CopyCounts",
    "configuration_blocker",
    "counts_for_batch",
    "enqueue_followup_locked",
    "enqueue_primary_locked",
    "mailing_reference",
    "note_body",
    "process_once",
]
