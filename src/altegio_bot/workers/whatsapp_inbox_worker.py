from __future__ import annotations

import asyncio
import hashlib
import logging
import re
import signal
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Collection, Final, Sequence

from sqlalchemy import and_, exists, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from altegio_bot.campaigns.runner import recompute_campaign_run_stats
from altegio_bot.chatwoot_affinity import AffinityOutcome, resolve_tenant_affinity
from altegio_bot.chatwoot_client import (
    OUTBOUND_MIRROR_MESSAGE_KIND,
    ChatwootAttachmentError,
    ChatwootClient,
    build_chatwoot_installation_id,
    build_wa_click_to_chat_url,
)
from altegio_bot.chatwoot_mirror_registry import find_recorded_mirror_message_id
from altegio_bot.chatwoot_outbox_route import (
    outbox_has_chatwoot_route_marker,
    outbox_meta_with_chatwoot_route,
    outbox_meta_with_single_inbox_general_route,
    resolve_jobless_bot_outbox_route,
    resolve_operator_outbox_route,
)
from altegio_bot.db import SessionLocal
from altegio_bot.delivery_retry_identity import (
    DELIVERY_RETRY_DEDUPE_PREFIX,
    DELIVERY_RETRY_JOB_TYPES,
    DELIVERY_RETRY_MAX_ATTEMPTS,
    RetryIdentity,
    StatusRetryChain,
    easyweek_reminder_retry_identity,
    easyweek_review_retry_identity,
    resolve_retry_chain_members,
    resolve_retry_identity,
    resolve_retry_reference,
    resolve_status_retry_chain,
)
from altegio_bot.easyweek_policy import (
    EASYWEEK_REMINDER_JOB_TYPES,
    EASYWEEK_REVIEW_JOB_TYPES,
    normalize_provider,
)
from altegio_bot.models.models import (
    INBOUND_AUTHENTICITY_SIGNED,
    PROVIDER_EASYWEEK,
    CampaignRecipient,
    Client,
    MessageJob,
    OutboxMessage,
    Record,
    WhatsAppEvent,
    WhatsAppInboundReceipt,
    WhatsAppSender,
)
from altegio_bot.perf import perf_log
from altegio_bot.providers.base import ChatwootRoute, WhatsAppProvider
from altegio_bot.providers.dummy import safe_send, safe_send_template
from altegio_bot.services import meta_circuit
from altegio_bot.services.meta_error_classifier import (
    DELIVERY_PERMANENT_ERROR_CODES,
    DELIVERY_TRANSIENT_ERROR_CODES,
    is_deterministic_meta_rejection,
    is_transient_provider_error,
    transient_error_reason,
)
from altegio_bot.settings import settings
from altegio_bot.webhooks.common import (
    ChatwootTenantIdentity,
    chatwoot_tenant_identity,
    list_or_empty,
    mapping_or_empty,
    nonempty_str,
    normalize_phone_candidate,
    optional_chatwoot_id,
    parse_chatwoot_inbox_company_map,
    positive_int,
    resolve_chatwoot_general_inbox,
    resolve_chatwoot_tenant_inbox,
    safe_log_value,
)
from altegio_bot.webhooks.whatsapp_statuses import HANDLED_STATUSES as _WA_HANDLED_STATUSES
from altegio_bot.webhooks.whatsapp_statuses import extract_statuses
from altegio_bot.whatsapp_consent import (
    LedgerState,
    apply_inbound_consent,
    ledger_matches_clause,
    ledger_state,
    lock_consent_addresses,
)
from altegio_bot.whatsapp_inbound_audio_registry import (
    _MEDIA_RECOVERY_HORIZON_HOURS,
    MEDIA_KIND_AUDIO,
    MEDIA_KIND_VIDEO,
    PAYLOAD_CARRIES_AN_INBOUND_VIDEO,
    AudioDeliveryAttempt,
    SettledMediaDelivery,
    claim_audio_delivery,
    deliveries_needing_attention,
    events_with_inbound_video,
    find_audio_delivery,
    record_audio_delivery_reason,
    record_media_delivery_refusal,
    refuse_claimed_media_delivery,
    release_audio_delivery_claim,
    settle_audio_delivery,
    settled_deliveries_for_chatwoot_message,
    settled_deliveries_for_wamid,
    touch_audio_delivery_checked,
    touch_event_media_recovery_checked,
)
from altegio_bot.whatsapp_inbound_commands import START_KEYWORDS as _START_KEYWORDS
from altegio_bot.whatsapp_inbound_commands import STOP_KEYWORDS as _STOP_KEYWORDS
from altegio_bot.whatsapp_inbound_commands import (
    consent_command,
    extract_message_text,
    first_command_token,
    normalize_command_text,
)
from altegio_bot.whatsapp_media import (
    InboundMediaError,
    download_inbound_audio,
    download_inbound_video,
)
from altegio_bot.whatsapp_window import is_whatsapp_customer_window_open, normalize_phone
from altegio_bot.workers.promo_lead_handler import (
    handle_promo_command,
    handle_promo_info_command,
)

logger = logging.getLogger("whatsapp_inbox_worker")

MARKETING_JOB_TYPES = (
    "review_3d",
    "repeat_10d",
    "comeback_3d",
)

# Re-exported for existing importers; defined in `delivery_retry_identity`
# alongside the identity rules that give the namespace its meaning.
_DELIVERY_RETRY_DEDUPE_PREFIX = DELIVERY_RETRY_DEDUPE_PREFIX
_DELIVERY_RETRY_DELAYS_SECONDS = (
    10 * 60,
    30 * 60,
    2 * 60 * 60,
    6 * 60 * 60,
)
_DELIVERY_STATUS_ORDER = {"sent": 0, "delivered": 1, "read": 2}
_SUCCESSFUL_DELIVERY_STATUSES = ("delivered", "read")

# Defined in `services.meta_error_classifier` alongside the numeric-only
# classifier the §46.3 evidence ledger uses, so the two cannot drift apart
# about what a code means. Behaviour here is unchanged.
_PERMANENT_DELIVERY_ERROR_CODES = DELIVERY_PERMANENT_ERROR_CODES
_TRANSIENT_DELIVERY_ERROR_CODES = DELIVERY_TRANSIENT_ERROR_CODES
_PERMANENT_DELIVERY_FAILURE_KEYWORDS = (
    "not a whatsapp user",
    "not registered on whatsapp",
    "invalid recipient",
    "invalid phone",
    "recipient has blocked",
    "opted out",
    "unsubscribed",
)
_PERMANENT_DELIVERY_CODE_10_KEYWORDS = (
    "permission",
    "auth",
    "access",
    "config",
    "credential",
    "token",
    "oauth",
    "unauthorized",
    "forbidden",
    "permanent",
)
_TRANSIENT_DELIVERY_FAILURE_KEYWORDS = (
    "transient",
    "temporary",
    "temporarily",
    "rate",
    "throttle",
    "throttled",
    "timeout",
    "timed out",
    "try again",
    "unavailable",
    "overloaded",
)

# Re-exported for existing importers. The sets, the tokenisation and the
# Cyrillic «стоп» of §46.4.1 live in `whatsapp_inbound_commands`, because the
# webhook ingress now has to reach the same verdict about the same message —
# and two parsers that drift apart would drift in the direction of messaging
# somebody who asked to be left alone.
STOP_KEYWORDS = _STOP_KEYWORDS
START_KEYWORDS = _START_KEYWORDS


def _promo_keywords() -> frozenset[str]:
    return frozenset(word.strip().lower() for word in settings.promo_secret_words.split(",") if word.strip())


# Derived from settings so the word list is configurable without code changes.
PROMO_KEYWORDS: frozenset[str] = _promo_keywords()

# Rank used to ensure OutboxMessage.status never regresses.
# A new status is applied only when its rank exceeds the current rank.
# 'failed' has rank 0 so it only applies when outbox is still in
# queued/sending state — never downgrades a delivered/read message.
_WA_STATUS_RANK: dict[str, int] = {
    "failed": 0,
    "queued": 1,
    "sending": 2,
    "sent": 3,
    "delivered": 4,
    "read": 5,
}

# Meta status values we will apply to OutboxMessage.


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _norm_phone(raw: object) -> str | None:
    """Type-safe phone normalisation shared with ingress and window logic.

    ``raw`` is a sender-controlled leaf (``messages[].from``) and may be any JSON
    type; a non-string degrades to ``None`` instead of reaching ``re.sub``.
    """
    return normalize_phone_candidate(raw)


def _normalize_reply_context_id(value: Any) -> str | None:
    """Normalize a WhatsApp ``context.id`` into a non-empty string or ``None``.

    Meta sends the replied-to wamid as a string, but a malformed/spoofed
    webhook could carry a non-string (int, dict, …) or whitespace.  Anything
    that is not a non-empty string becomes ``None`` so it never reaches a
    String-column lookup.
    """
    if not isinstance(value, str):
        return None
    value = value.strip()
    return value or None


# Both aliases of the shared parser, kept under their historical private names
# so existing importers and tests are untouched.
_norm_text = normalize_command_text
_extract_message_text = extract_message_text


def _parse_command(text: str) -> str | None:
    """``"stop"``, ``"start"``, ``"promo"`` or ``None`` for one message.

    Consent is answered by the shared parser; the promo funnel keeps its own
    settings-driven keywords here, because a marketing trigger has no business
    being decided by the module that decides whether marketing is allowed.

    Both read the SAME first token, so the two verdicts cannot disagree about
    where the command ends — and a consent command always wins, which is the
    order this project already had.
    """
    command = consent_command(text)
    if command is not None:
        return command

    token = first_command_token(text)
    if token and token in _promo_keywords():
        return "promo"

    return None


_OPERATOR_RELAY_MARKER_KEY = "_chatwoot_operator_relay"


def _is_operator_relay(payload: dict[str, Any]) -> bool:
    """Return True if this event is an operator relay from Chatwoot.

    Operator relay events carry _chatwoot_operator_relay in the payload,
    written by the Chatwoot webhook handler.  They must be sent to Meta,
    NOT forwarded back to Chatwoot (that would duplicate the message the
    operator already sees in their own Chatwoot UI).

    Membership alone is not enough: a spoofed ``{"_chatwoot_operator_relay": []}``
    would route here and then crash on ``relay.get(...)``. Require the marker to
    be a dict so a malformed one is treated as a non-relay event, not relayed.
    """
    return isinstance(payload.get(_OPERATOR_RELAY_MARKER_KEY), dict)


def _is_chatwoot_origin(event: WhatsAppEvent, payload: dict[str, Any]) -> bool:
    """Return True if this event originated from Chatwoot (not from Meta directly).

    Prevents an infinite loop:
    Chatwoot webhook -> WhatsAppEvent -> worker -> forward to Chatwoot -> Chatwoot webhook -> ...

    Origin is decided ONLY by markers the Chatwoot webhook itself stamps: the
    "_chatwoot" payload key and the "chatwoot:" dedupe_key prefix.
    ``chatwoot_conversation_id`` is deliberately NOT an origin signal: it is a
    source-only marker, while forwarding a real Meta inbound records its
    destination separately (``forwarded_chatwoot_conversation_id``), so a Meta
    event must never flip into "chatwoot-origin" after being forwarded.
    """
    if "_chatwoot" in payload:
        return True
    if isinstance(event.dedupe_key, str) and event.dedupe_key.startswith("chatwoot:"):
        return True
    return False


def _event_origin_for_metrics(event: WhatsAppEvent, payload: dict[str, Any]) -> str:
    """Classify an event's origin for observability (metrics/log context only).

    This is intentionally SEPARATE from :func:`_is_chatwoot_origin`, which
    governs inbound loop prevention and must stay True only for the
    "_chatwoot" payload marker and the "chatwoot:" dedupe_key prefix.

    Operator relay events ("_chatwoot_operator_relay" payload, "chatwoot_out:"
    dedupe_key) are Chatwoot-authored but are NOT inbound-loop chatwoot-origin,
    so without a dedicated bucket they would be mislabeled "meta".  They get
    their own label here to remove that observability noise; classification
    has no effect on delivery or loop-prevention behavior.
    """
    if _is_operator_relay(payload):
        return "chatwoot_operator_relay"
    if _is_chatwoot_origin(event, payload):
        return "chatwoot"
    return "meta"


async def _pick_sender(
    session: AsyncSession,
    phone_number_id: object,
) -> tuple[int | None, int | None]:
    # Only a non-empty string may reach the String-column lookup; a dict/list/
    # bool/number would make the driver raise on parameter binding. Malformed →
    # "no sender", so the action is safely ignored (no send).
    phone_number_id = nonempty_str(phone_number_id)
    if not phone_number_id:
        return None, None

    stmt = (
        select(WhatsAppSender)
        .where(WhatsAppSender.phone_number_id == phone_number_id)
        .where(WhatsAppSender.is_active.is_(True))
        .limit(1)
    )
    res = await session.execute(stmt)
    sender = res.scalar_one_or_none()
    if sender is None:
        return None, None

    return int(sender.id), int(sender.company_id)


def _company_hint_from_inbox(
    chatwoot_inbox_id: object,
) -> tuple[ChatwootTenantIdentity | None, str | None]:
    """Resolve an authoritative tenant hint from a Chatwoot inbox.

    Returns (tenant, error) with STABLE, non-sensitive error codes. The
    inbox-company map is parsed/validated once by
    :func:`parse_chatwoot_inbox_company_map`; this function never touches a raw
    ``json.loads`` result.

    Contract:
    - map not configured ("" / "{}") → (None, None): fall through to the legacy
      phone_number_id fallback.
    - map invalid → (None, "invalid_inbox_company_map").
    - map configured (valid): the inbox_id is MANDATORY and there is NO
      phone_number_id fallback (that would route to the wrong tenant):
        * inbox_id absent          → (None, "missing_inbox_id");
        * inbox_id not a positive int → (None, "invalid_inbox_id");
        * inbox_id not in the map  → (None, "inbox_mapping_missing");
        * provider-less legacy map → fail-closed;
        * inbox_id in the map      → ((provider, company_id), None).
    """
    parsed = parse_chatwoot_inbox_company_map(settings.chatwoot_inbox_company_map)

    if not parsed.configured:
        return None, None  # not configured → legacy fallback allowed

    if not parsed.valid:
        # Never persist/return raw config or exception text.
        logger.warning("operator_relay: invalid CHATWOOT_INBOX_COMPANY_MAP")
        return None, "operator_relay: invalid_inbox_company_map"

    if not parsed.provider_scoped:
        logger.warning("operator_relay: provider scope missing from CHATWOOT_INBOX_COMPANY_MAP")
        return None, "operator_relay: provider_scope_missing"

    # Configured map: inbox_id is required and must be a valid positive int. No
    # fallback to phone_number_id — that could route to the wrong company.
    if chatwoot_inbox_id is None:
        return None, "operator_relay: missing_inbox_id"

    inbox_int = positive_int(chatwoot_inbox_id)
    if inbox_int is None:
        # inbox_id is sender-controlled: keep it out of the returned error.
        logger.warning(
            "operator_relay: invalid inbox_id inbox_id=%s",
            safe_log_value(chatwoot_inbox_id, limit=32),
        )
        return None, "operator_relay: invalid_inbox_id"

    if inbox_int not in parsed.mapping:
        logger.warning(
            "operator_relay: inbox not in company map inbox_id=%s — fail-closed",
            safe_log_value(chatwoot_inbox_id, limit=32),
        )
        return None, "operator_relay: inbox_mapping_missing"

    return parsed.mapping[inbox_int], None


# Errors from the General-affinity path, as opposed to every other relay
# refusal. Only these owe the operator a private note: the reply looked
# perfectly normal in Chatwoot and silently went nowhere.
_GENERAL_AFFINITY_BLOCKED_PREFIX = "operator_relay: general_affinity_"

# Static, non-PII, and deliberately identical for every blocked outcome the
# operator can act on the same way. The reason code lives in the event and the
# logs; the note tells a human what happened, without naming the customer.
_GENERAL_AFFINITY_BLOCKED_NOTE = (
    "⚠️ Diese Nachricht wurde NICHT per WhatsApp an den Kunden gesendet.\n\n"
    "Die Filiale liess sich für diesen Kontakt nicht eindeutig bestimmen, "
    "deshalb wurde keine Absendernummer gewählt.\n\n"
    "Bitte antworte aus der Filial-Inbox (Karlsruhe, Durlach oder Rastatt), "
    "zu der dieser Kunde gehört."
)

# PR-7.4. Terminal refusals of the single-inbox relay owe the operator the same
# warning — but NOT the same advice. While the rollback is active the branch
# inboxes are exactly where a reply must not be written, so pointing at them
# would send the operator round the loop that just failed.
_SINGLE_INBOX_BLOCKED_PREFIX = "operator_relay: single_inbox_"

_SINGLE_INBOX_BLOCKED_NOTE = (
    "⚠️ Diese Nachricht wurde NICHT per WhatsApp an den Kunden gesendet.\n\n"
    "Antworten sind zurzeit nur aus der General-Inbox möglich.\n\n"
    "Bitte öffne diesen Kontakt in der General-Inbox und schreibe die Antwort "
    "dort noch einmal."
)


def _blocked_note_text(reason: str) -> str:
    """Which static warning this refusal earns. Never interpolates anything."""
    if reason.startswith(_SINGLE_INBOX_BLOCKED_PREFIX):
        return _SINGLE_INBOX_BLOCKED_NOTE
    return _GENERAL_AFFINITY_BLOCKED_NOTE


# The durable marker for that note.
#
# It lives on the event's payload as a SIBLING of `_chatwoot_operator_relay`,
# never inside it: the relay envelope is captured audit data and stays byte for
# byte as the webhook wrote it. The payload of a relay event is itself a
# synthesized envelope (webhooks/chatwoot.py builds it), not raw Meta data, so
# a technical key beside it carries no other authoritative meaning.
#
# A column would have been cleaner, but this fix may not add schema — and the
# obligation MUST outlive the process: the event is already terminal
# `processed`, so no other recovery path will ever revisit it.
_GENERAL_NOTE_KEY = "_general_affinity_note"
_NOTE_PENDING = "pending"
_NOTE_SENT = "sent"
_NOTE_FAILED = "failed"
_NOTE_DISABLED = "disabled"


def _blocked_note_marker(reason: str) -> dict[str, Any]:
    """The pending obligation, written in the terminal transaction itself."""
    return {
        "status": _NOTE_PENDING,
        "reason": reason,
        "attempts": 0,
        "updated_at": utcnow().isoformat(),
    }


def _stamp_blocked_note(event: WhatsAppEvent, marker: dict[str, Any]) -> None:
    """Persist the marker, replacing the payload dict so SQLAlchemy sees it."""
    payload = dict(event.payload or {})
    payload[_GENERAL_NOTE_KEY] = marker
    event.payload = payload


async def _persist_blocked_note_marker(event_id: int, marker: dict[str, Any]) -> None:
    """Short transaction of its own — never open during a Chatwoot call."""
    async with SessionLocal() as session:
        async with session.begin():
            event = await session.get(WhatsAppEvent, event_id)
            if event is None:
                return
            _stamp_blocked_note(event, marker)


async def _send_general_affinity_blocked_note(
    event_id: int,
    conversation_id: int,
    reason: str,
    *,
    attempts: int = 0,
) -> None:
    """Tell the operator their reply was not delivered.

    Shared by both terminal refusal families — an unprovable General reply
    (PR-7.2) and a refused single-inbox relay (PR-7.4). The *reason* picks the
    static text; nothing about the customer, the sender or the configuration
    is ever interpolated into it.

    Runs AFTER the transaction is committed — a Chatwoot call must never be made
    with a PostgreSQL transaction open. Never raises: failing here must not
    resurrect the relay, and there is nothing to send anyway, since no sender
    was ever chosen.

    The durable marker is what makes this survivable. A transient Chatwoot
    failure leaves it `pending` so the next recovery cycle retries; only after
    :data:`_TERMINAL_ACTION_MAX_ATTEMPTS` does it become terminal `failed`.

    At-least-once, deliberately: Chatwoot may accept the note and the worker may
    die before recording it, so a rare duplicate warning is possible. On this
    single-worker topology that is the right trade — a repeated warning is
    harmless, a silently lost one is not.
    """
    attempt = attempts + 1
    if not settings.chatwoot_operator_reopen_private_note_enabled:
        # Terminal `disabled`, never an eternally pending row.
        logger.info("operator_relay: blocked note disabled conv_id=%s reason=%s", conversation_id, reason)
        await _persist_blocked_note_marker(
            event_id,
            {"status": _NOTE_DISABLED, "reason": reason, "attempts": attempts, "updated_at": utcnow().isoformat()},
        )
        return

    cw = ChatwootClient()
    try:
        await cw.send_message(
            conversation_id,
            _blocked_note_text(reason),
            message_type="outgoing",
            private=True,
        )
        logger.info("operator_relay: blocked note sent conv_id=%s reason=%s", conversation_id, reason)
        await _persist_blocked_note_marker(
            event_id,
            {"status": _NOTE_SENT, "reason": reason, "attempts": attempt, "updated_at": utcnow().isoformat()},
        )
    except Exception as exc:
        # A Chatwoot exception may carry a URL, a token or a response body:
        # the class name is the only part that may be recorded.
        error_type = type(exc).__name__
        exhausted = attempt >= _TERMINAL_ACTION_MAX_ATTEMPTS
        logger.warning(
            "operator_relay: blocked note failed conv_id=%s reason=%s error_type=%s attempts=%s",
            conversation_id,
            reason,
            error_type,
            attempt,
        )
        await _persist_blocked_note_marker(
            event_id,
            {
                "status": _NOTE_FAILED if exhausted else _NOTE_PENDING,
                "reason": reason,
                "attempts": attempt,
                "error_type": error_type,
                "updated_at": utcnow().isoformat(),
            },
        )
    finally:
        await cw.aclose()


async def dispatch_pending_general_affinity_notes(*, limit: int | None = None) -> int:
    """Finish blocked-General notes whose delivery never completed.

    The event is terminal `processed` with no Outbox, so no other recovery path
    revisits it: without this step a crash between the commit and the Chatwoot
    call would leave the operator permanently unwarned.

    Bounded batch. Never calls Meta, never resolves a sender, never creates an
    Outbox row and never re-runs the relay — it only finishes the note.
    """
    batch = limit or settings.chatwoot_operator_relay_recovery_batch_size
    async with SessionLocal() as session:
        rows = (
            await session.execute(
                select(WhatsAppEvent.id, WhatsAppEvent.chatwoot_conversation_id, WhatsAppEvent.payload)
                .where(WhatsAppEvent.payload[_GENERAL_NOTE_KEY]["status"].astext == _NOTE_PENDING)
                .order_by(WhatsAppEvent.id.asc())
                .limit(batch)
            )
        ).all()

    dispatched = 0
    for event_id, conversation_id, payload in rows:
        marker = (payload or {}).get(_GENERAL_NOTE_KEY) or {}
        if conversation_id is None:
            # Nothing to post into: close it out rather than retry forever.
            await _persist_blocked_note_marker(
                int(event_id),
                {**marker, "status": _NOTE_FAILED, "updated_at": utcnow().isoformat()},
            )
            continue
        try:
            await _send_general_affinity_blocked_note(
                int(event_id),
                int(conversation_id),
                str(marker.get("reason") or ""),
                attempts=int(marker.get("attempts") or 0),
            )
            dispatched += 1
        except Exception as exc:
            # One stuck note must never stop the rest of the batch.
            logger.error(
                "operator_relay: blocked note dispatch failed event_id=%s error_type=%s",
                event_id,
                type(exc).__name__,
            )
    return dispatched


def _inbound_mode_forces_general() -> bool:
    """`general` mode: show every customer inbound in the one General inbox.

    Display only. It never relaxes the proof an operator reply needs before a
    sender is chosen, and it never reuses another inbox's conversation.
    """
    return settings.chatwoot_inbound_routing_mode == "general"


async def _inbound_affinity_inbox(
    session: AsyncSession,
    phone_e164: str,
) -> tuple[int | None, ChatwootRoute, str | None]:
    """Where a contextless customer inbound belongs, in `affinity` mode.

    Returns ``(inbox_id, route, routing_error)``.

    NO_EVIDENCE is the only outcome that may land in General — that is what
    General is for. AMBIGUOUS and INVALID are surfaced as routing errors
    instead: showing a conversation in the wrong branch invites an operator to
    answer as the wrong salon.
    """
    if settings.chatwoot_inbound_routing_mode != "affinity":
        return None, ChatwootRoute.GENERAL, None

    result = await resolve_tenant_affinity(session, _phone_variants(phone_e164))
    if result.outcome is AffinityOutcome.NO_EVIDENCE:
        return None, ChatwootRoute.GENERAL, None
    if not result.is_proven:
        logger.info(
            "inbound_affinity: unresolved outcome=%s source=%s reason=%s",
            result.outcome.value,
            result.source,
            result.reason,
        )
        return None, ChatwootRoute.GENERAL, f"affinity_{result.outcome.value}"

    inbox_id, routing_error = _inbound_target_inbox(
        chatwoot_route=ChatwootRoute.TENANT,
        tenant_provider=result.identity.provider,
        company_id=result.identity.company_id,
        tenant_error=None,
    )
    if routing_error is not None:
        # Proven tenant with no usable inbox mapping is a configuration fault,
        # never a reason to quietly fall back to General.
        return None, ChatwootRoute.GENERAL, routing_error
    logger.info(
        "inbound_affinity: routed provider=%s company_id=%s source=%s",
        result.identity.provider,
        result.identity.company_id,
        result.source,
    )
    return inbox_id, ChatwootRoute.TENANT, None


async def _general_relay_tenant_hint(
    session: AsyncSession,
    *,
    chatwoot_inbox_id: object,
    phone_e164: str,
) -> tuple[ChatwootTenantIdentity | None, str | None]:
    """Tenant for an operator reply written in the validated General inbox.

    Returns ``(identity, error)``. Called only after the branch map has already
    refused the inbox, so this is the last chance for a legitimate General
    reply — and the first chance for an arbitrary unmapped inbox to be refused
    for good.

    Fail-closed at every step:

    * the inbox must be EXACTLY the configured General one, and General must
      still pass its own distinct-from-branches validation;
    * routing mode must be `affinity` or `general` — `context` keeps today's
      behaviour, where a General reply is simply blocked;
    * only a PROVEN tenant yields a hint. NO_EVIDENCE, AMBIGUOUS and INVALID
      all block, because choosing a branch for an operator reply means sending
      a customer a message from the wrong salon.
    """
    mode = settings.chatwoot_inbound_routing_mode
    if mode not in {"affinity", "general"}:
        return None, "operator_relay: inbox_mapping_missing"

    parsed = parse_chatwoot_inbox_company_map(settings.chatwoot_inbox_company_map)
    general_id, general_err = resolve_chatwoot_general_inbox(parsed, settings.chatwoot_inbox_id)
    if general_err is not None:
        logger.warning("operator_relay: general inbox invalid err=%s", general_err)
        return None, f"operator_relay: {general_err}"
    if general_id is None:
        return None, "operator_relay: inbox_mapping_missing"

    inbox_int = positive_int(chatwoot_inbox_id)
    if inbox_int is None or inbox_int != general_id:
        # Not General: an arbitrary unmapped inbox keeps its existing outcome
        # and never reaches the resolver.
        return None, "operator_relay: inbox_mapping_missing"

    result = await resolve_tenant_affinity(session, _phone_variants(phone_e164))
    if not result.is_proven:
        logger.info(
            "operator_relay: general affinity unresolved outcome=%s source=%s reason=%s",
            result.outcome.value,
            result.source,
            result.reason,
        )
        return None, f"operator_relay: general_affinity_{result.outcome.value}"

    logger.info(
        "operator_relay: general affinity resolved provider=%s company_id=%s source=%s",
        result.identity.provider,
        result.identity.company_id,
        result.source,
    )
    return result.identity, None


# ── PR-7.4: single-inbox operator relay ─────────────────────────────────────
#
# The rollback this supports is narrow on purpose. A customer who writes FIRST
# has no booking, no client row and no prior delivery, so `resolve_tenant_affinity`
# answers NO_EVIDENCE — correctly — and the operator's General reply dies as
# `general_affinity_no_evidence`. Emptying CHATWOOT_INBOX_COMPANY_MAP does not
# help on its own: every branch sender shares one Meta phone_number_id, so the
# legacy phone-number fallback ends in `ambiguous_sender`.
#
# The answer is NOT "pick a sender". It is "use the ONE sender the operator
# configured, and prove it is the right one". The id comes from
# CHATWOOT_SINGLE_INBOX_OPERATOR_SENDER_ID, the row is read by primary key, and
# every precondition is checked before any provider call. There is no LIMIT 1,
# no min(id), no first-element and no row-order anywhere on this path.
#
# Automatic MessageJob sends never reach here: this function is called only
# from the Chatwoot operator relay.


def _single_inbox_relay_armed() -> bool:
    """True only when an explicit single-inbox sender id is configured."""
    return settings.chatwoot_single_inbox_operator_sender_id > 0


async def _resolve_single_inbox_relay_sender(
    session: AsyncSession,
    *,
    chatwoot_inbox_id: object,
    phone_number_id: object,
) -> tuple[int | None, int | None, str | None]:
    """(sender_id, company_id, error) for the one-inbox rollback.

    Fail-closed at every step, and terminal on failure: no Meta call, no Outbox
    row, and no fallback to the ambiguity-prone phone_number_id path. Reason
    codes are stable constants — never config, phones, text or raw env.
    """
    configured_sender_id = settings.chatwoot_single_inbox_operator_sender_id

    # 1. The configuration combination itself must be the supported one. A
    #    branch map or a non-`general` routing mode means the deployment is
    #    still multi-inbox, and the emergency sender has no business there.
    if parse_chatwoot_inbox_company_map(settings.chatwoot_inbox_company_map).configured:
        logger.warning("operator_relay: single-inbox sender configured while a branch map is set — fail-closed")
        return None, None, "operator_relay: single_inbox_config_invalid"

    if settings.chatwoot_inbound_routing_mode != "general":
        logger.warning("operator_relay: single-inbox sender configured outside general routing mode — fail-closed")
        return None, None, "operator_relay: single_inbox_config_invalid"

    general_inbox_id = positive_int(settings.chatwoot_inbox_id)
    if general_inbox_id is None:
        logger.warning("operator_relay: single-inbox sender configured without a positive General inbox — fail-closed")
        return None, None, "operator_relay: single_inbox_config_invalid"

    # 2. The reply must come from EXACTLY that inbox. A historical branch inbox
    #    — and the native Chatwoot WhatsApp inbox, which is not General either —
    #    never borrows this sender.
    inbox_int = positive_int(chatwoot_inbox_id)
    if inbox_int is None or inbox_int != general_inbox_id:
        logger.warning(
            "operator_relay: single-inbox reply from a non-General inbox inbox_id=%s — fail-closed",
            safe_log_value(chatwoot_inbox_id, limit=32),
        )
        return None, None, "operator_relay: single_inbox_not_general"

    # 3. The sender row itself, by primary key.
    sender = await session.get(WhatsAppSender, configured_sender_id)
    if sender is None:
        logger.warning(
            "operator_relay: single-inbox sender_id=%s not found — fail-closed",
            configured_sender_id,
        )
        return None, None, "operator_relay: single_inbox_sender_not_found"

    if not sender.is_active:
        logger.warning(
            "operator_relay: single-inbox sender_id=%s is inactive — fail-closed",
            configured_sender_id,
        )
        return None, None, "operator_relay: single_inbox_sender_inactive"

    # 4. It must be the number this relay carries AND the number this
    #    deployment owns. Either mismatch means the reply would leave from a
    #    line nobody proved, so both are checked, not one.
    relay_pnid = nonempty_str(phone_number_id)
    meta_pnid = nonempty_str(settings.meta_wa_phone_number_id)
    sender_pnid = nonempty_str(sender.phone_number_id)
    if relay_pnid is None or meta_pnid is None or sender_pnid is None:
        logger.warning(
            "operator_relay: single-inbox sender_id=%s has no comparable phone_number_id — fail-closed",
            configured_sender_id,
        )
        return None, None, "operator_relay: single_inbox_sender_phone_mismatch"
    if sender_pnid != relay_pnid or sender_pnid != meta_pnid:
        logger.warning(
            "operator_relay: single-inbox sender_id=%s phone_number_id mismatch — fail-closed",
            configured_sender_id,
        )
        return None, None, "operator_relay: single_inbox_sender_phone_mismatch"

    # 5. Provider and company must still form a valid CRM identity: the Outbox
    #    row this produces is later read back as tenant evidence.
    identity = chatwoot_tenant_identity(sender.provider, sender.company_id)
    if identity is None:
        logger.warning(
            "operator_relay: single-inbox sender_id=%s carries an invalid tenant identity — fail-closed",
            configured_sender_id,
        )
        return None, None, "operator_relay: single_inbox_sender_identity_invalid"

    logger.info(
        "operator_relay: resolved via single-inbox sender_id=%s provider=%s company_id=%s inbox_id=%s",
        int(sender.id),
        identity.provider,
        identity.company_id,
        general_inbox_id,
    )
    return int(sender.id), int(identity.company_id), None


async def _resolve_relay_sender(
    session: AsyncSession,
    phone_number_id: object,
    *,
    tenant_hint: ChatwootTenantIdentity | None = None,
) -> tuple[int | None, int | None, str | None]:
    """Strict, fail-closed sender resolution for operator relay.

    Returns (sender_id, company_id, error).
    error is None on success; non-None means the relay must be blocked.

    If tenant_hint is provided by the provider-scoped inbox map, senders are
    filtered by the complete authoritative pair. A numeric company id alone is
    never used to discard a colliding provider.

    Resolution rules (in order):
    - 0 active senders → error.
    - tenant_hint given → filter to that exact provider/company pair.
    - Active senders span >1 distinct company_ids → ambiguous error.
      Picking one would silently route through the wrong company context.
    - Multiple active senders but all in the same company → pick
      deterministically:
        1. prefer sender_code == 'default';
        2. fallback: sender with the lowest id.
    """
    # A non-string id (dict/list/…) is treated as missing, not bound into SQL.
    # Returned errors are STABLE reason codes: the id is sender-controlled and
    # must never end up in event.error or a raw log line (injection/PII). The raw
    # id is only ever logged separately, escaped, via safe_log_value.
    safe_pnid = nonempty_str(phone_number_id)
    if not safe_pnid:
        return None, None, "operator_relay: missing_phone_number_id"

    stmt = (
        select(WhatsAppSender)
        .where(WhatsAppSender.phone_number_id == safe_pnid)
        .where(WhatsAppSender.is_active.is_(True))
    )
    res = await session.execute(stmt)
    senders = list(res.scalars().all())

    if not senders:
        logger.warning(
            "operator_relay: no active sender phone_number_id=%s",
            safe_log_value(safe_pnid, limit=32),
        )
        return None, None, "operator_relay: sender_not_found"

    # ── Hint path: inbox mapping resolved a specific company ───────────
    if tenant_hint is not None:
        hinted = [s for s in senders if s.provider == tenant_hint.provider and s.company_id == tenant_hint.company_id]
        if not hinted:
            logger.warning(
                "operator_relay: no active sender in hinted identity phone_number_id=%s company_id=%s provider=%s",
                safe_log_value(safe_pnid, limit=32),
                tenant_hint.company_id,
                tenant_hint.provider,
            )
            return None, None, "operator_relay: sender_not_found_for_tenant"
        default_s = [s for s in hinted if s.sender_code == "default"]
        chosen = sorted(default_s or hinted, key=lambda s: s.id)[0]
        logger.info(
            "operator_relay: resolved via inbox_company_map sender_id=%s provider=%s company_id=%s",
            chosen.id,
            chosen.provider,
            chosen.company_id,
        )
        return int(chosen.id), int(chosen.company_id), None

    # ── Default path: no hint, existing safety-guard ───────────────────
    distinct_companies = {s.company_id for s in senders}
    distinct_providers = {s.provider for s in senders}

    if len(distinct_companies) > 1:
        # company_ids come from the DB (not sender-controlled) → safe to log.
        cids = ",".join(sorted(str(c) for c in distinct_companies))
        logger.warning(
            "operator_relay: ambiguous sender routing phone_number_id=%s matched %d senders company_ids=%s — blocking",
            safe_log_value(safe_pnid, limit=32),
            len(senders),
            cids,
        )
        return None, None, "operator_relay: ambiguous_sender"

    if len(distinct_providers) > 1:
        logger.warning("operator_relay: sender identity spans multiple providers — blocking")
        return None, None, "operator_relay: ambiguous_sender_provider"

    default_senders = [s for s in senders if s.sender_code == "default"]
    chosen = sorted(default_senders or senders, key=lambda s: s.id)[0]
    return int(chosen.id), int(chosen.company_id), None


def _phone_variants(phone_e164: str) -> list[str]:
    digits = re.sub(r"\D+", "", phone_e164)
    variants = {
        phone_e164,
        digits,
        f"+{digits}",
    }
    return [v for v in variants if v]


def _payload_message_from_matches_phone(payload: dict[str, Any], phone_e164: str) -> bool:
    expected = normalize_phone_candidate(phone_e164)
    if expected is None:
        return False

    for entry in list_or_empty(payload.get("entry")):
        if not isinstance(entry, dict):
            continue
        for change in list_or_empty(entry.get("changes")):
            if not isinstance(change, dict):
                continue
            value = change.get("value") or {}
            if not isinstance(value, dict):
                continue
            # list_or_empty (not `or []`): a historical/replay payload with a
            # truthy non-list messages (e.g. 123) must not crash this secondary
            # scan, and a valid entry later in the list must still be reached.
            for msg in list_or_empty(value.get("messages")):
                if not isinstance(msg, dict):
                    continue
                if normalize_phone_candidate(msg.get("from")) == expected:
                    return True
    return False


async def _set_opt_out(
    session: AsyncSession,
    *,
    phone_e164: str,
    opted_out: bool,
    reason: str,
    only_when_unset: bool = False,
    expect_ledger: LedgerState | None = None,
    card_ids: Collection[int] | None = None,
) -> int:
    """Project a consent answer onto the legacy card flags.

    ``only_when_unset`` is for CONVERGENCE rather than for a decision: it brings
    a card that disagrees with the ledger into line without touching a card that
    already agrees. The difference matters because ``wa_opted_out_at`` and
    ``wa_opt_out_reason`` describe WHEN and WHY somebody refused, and restamping
    them every time a refused START arrives would overwrite that history with
    the time of the message that changed nothing.

    ``expect_ledger`` is the premise this write rests on, carried INTO the
    statement. Deriving the value and writing it are two statements, and a newer
    STOP can be decided and projected between them by the handler of another
    event — after which the older handler would write its stale answer over the
    newer one, leaving the ledger refusing while this flag said sendable. A lock
    held across the gap is not available: this transaction goes on to
    acknowledge the customer over HTTP. So the UPDATE re-asks the question
    itself, and lands only while the answer is still the one it was derived
    from.

    ``card_ids`` restricts the write to rows the caller has already locked, and
    it is what keeps the serialised path's lock order intact. Matching by phone
    alone could reach a card that started matching this address after the
    caller's card-lock query ran, and taking that row's lock here — after the
    consent locks — is exactly the inversion that deadlocked the projection
    against the contact proof that moved the card. ``None`` means the
    unserialised path, which holds no locks to be consistent with.
    """
    variants = _phone_variants(phone_e164)

    if opted_out:
        values: dict[str, Any] = {
            "wa_opted_out": True,
            "wa_opted_out_at": utcnow(),
            "wa_opt_out_reason": reason,
        }
    else:
        values = {
            "wa_opted_out": False,
            "wa_opted_out_at": None,
            "wa_opt_out_reason": None,
        }

    stmt = update(Client).where(Client.phone_e164.in_(variants)).values(**values)
    if card_ids is not None:
        stmt = stmt.where(Client.id.in_(list(card_ids)))
    if only_when_unset:
        stmt = stmt.where(Client.wa_opted_out.is_(not opted_out))
    if expect_ledger is not None:
        stmt = stmt.where(ledger_matches_clause(phone_e164, expect_ledger))

    res = await session.execute(stmt)
    return int(getattr(res, "rowcount", 0) or 0)


async def _cancel_marketing_jobs(
    session: AsyncSession,
    *,
    phone_e164: str,
    job_ids: Collection[int] | None = None,
) -> int:
    if job_ids is not None and not job_ids:
        return 0
    variants = _phone_variants(phone_e164)

    stmt = select(Client.id).where(Client.phone_e164.in_(variants))
    res = await session.execute(stmt)
    client_ids = [int(x) for x in res.scalars().all()]
    if not client_ids:
        return 0

    upd = (
        update(MessageJob)
        .where(MessageJob.client_id.in_(client_ids))
        .where(MessageJob.status == "queued")
        .where(MessageJob.job_type.in_(MARKETING_JOB_TYPES))
        .values(
            status="canceled",
            updated_at=utcnow(),
            last_error="Canceled: client unsubscribed",
        )
    )
    if job_ids is not None:
        # The serialised projection may only write rows locked before consent.
        # Keep the current phone, status and type predicates as well: an id is
        # a lock boundary, not permission to cancel a different recipient's job.
        upd = upd.where(MessageJob.id.in_(sorted(job_ids)))
    res2 = await session.execute(upd)
    return int(getattr(res2, "rowcount", 0) or 0)


async def _event_receipts(session: AsyncSession, event: WhatsAppEvent) -> list[WhatsAppInboundReceipt]:
    """The receipts the ingress wrote for this delivery, in message order.

    Empty for every event stored before this phase existed, and for an event a
    test or a recovery path created directly. Each caller below says what it
    does in that case, and in every case it is what this worker did before the
    receipts existed.
    """
    if event.id is None:
        return []
    return list(
        (
            await session.scalars(
                select(WhatsAppInboundReceipt)
                .where(WhatsAppInboundReceipt.whatsapp_event_id == int(event.id))
                .order_by(WhatsAppInboundReceipt.message_index.asc())
            )
        ).all()
    )


async def _actions_on_allowed_routes(
    session: AsyncSession,
    event: WhatsAppEvent,
    actions: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Only the actions whose OWN message the ingress accepted.

    Per message, which is the fix. Filtering by ADDRESS was wrong in a way that
    had an outbound consequence: a delivery carrying a START on a refused sender
    route and a STOP on an allowed one named an address with at least one
    accepted message, so the whole address passed, the first action survived,
    and the worker answered a positive acknowledgement — through the sender the
    refused route named — while the ledger and the card were recording the
    refusal.

    Position is the join. ``_extract_actions`` and the receipt extractor both
    walk entry → changes → messages and both skip exactly the messages whose
    sender does not normalise, so the n-th action is the n-th receipt; the sender
    address is compared on every row as the standing proof that it still is. A
    delivery whose two readings do not line up yields NOTHING: that is a
    disagreement about one payload, and acting on none of it is the honest
    answer, never guessing which message a verdict belongs to.

    An event with no receipts is returned untouched, which is the historical
    contract exactly. Re-deciding an old delivery against today's allow list
    would rewrite history in both directions — a route refused then becoming an
    executable command now, one accepted then becoming a refusal.
    """
    receipts = await _event_receipts(session, event)
    if not receipts:
        return actions
    by_index = {int(receipt.message_index): receipt for receipt in receipts}
    allowed: list[dict[str, Any]] = []
    for index, action in enumerate(actions):
        receipt = by_index.get(index)
        if receipt is None or str(receipt.wa_address) != str(action.get("phone_e164") or ""):
            logger.warning(
                "Inbound receipts do not line up with the payload for event id=%s; acting on none of it",
                event.id,
            )
            return []
        if receipt.route_allowed is False:
            continue
        allowed.append(action)
    if len(by_index) != len(actions):
        logger.warning(
            "Inbound receipt count does not match the payload for event id=%s; acting on none of it",
            event.id,
        )
        return []
    return allowed


async def _inbound_commands(
    session: AsyncSession,
    event: WhatsAppEvent,
    actions: list[dict[str, Any]],
) -> list[tuple[str, str]]:
    """``(address, command)`` for every command this delivery may act on.

    Read from the receipts when there are any, because they are the record of
    what arrived AND of which routes were accepted — the same rows the durable
    consent pass worked from, so the legacy card flags below cannot end up
    disagreeing with the ledger about which messages existed. A refused route is
    skipped here and nowhere else has to remember to skip it.

    Falls back to the parsed actions for an event with no receipts, which is
    what this worker read before the receipts existed.
    """
    receipts = await _event_receipts(session, event)
    if receipts:
        return [
            (str(receipt.wa_address), str(receipt.command))
            for receipt in receipts
            if receipt.route_allowed is not False and receipt.command in ("stop", "start")
        ]
    pairs: list[tuple[str, str]] = []
    for action in actions:
        command = action.get("cmd")
        phone = action.get("phone_e164")
        if command in ("stop", "start") and isinstance(phone, str) and phone:
            pairs.append((phone, command))
    return pairs


@dataclass(frozen=True)
class CommandProjection:
    """What one address's commands turned into, after the ledger had its say."""

    # The command the SETTLED state corresponds to — "stop" when the ledger
    # refuses, "start" when it has proven an opt-in — and therefore the one an
    # acknowledgement may describe. Not the first command in the payload, and
    # not necessarily the one that was asked for.
    command: str
    ledger_state: str | None
    opted_out: bool
    clients_updated: int
    jobs_canceled: int
    # Did this delivery actually ASK for the state that settled? ``False`` means
    # the settled answer is one nobody in this delivery requested — a START the
    # ledger refused, a STOP it proved to be a replay — and there is then
    # nothing to confirm. Silence, rather than a sentence that contradicts the
    # record.
    agreed: bool
    refusal_reason: str | None = None


async def _apply_inbound_command_flags(
    session: AsyncSession,
    commands: list[tuple[str, str]],
    *,
    serialised: bool = False,
) -> dict[str, CommandProjection]:
    """Project the LEDGER's answer onto the legacy card state, per address.

    §46.4.1: a webhook delivery may carry several messages from several people,
    and a refusal in the second one counts exactly as much as one in the first.
    This worker historically acted on ``actions[0]`` alone, so a STOP that
    happened to arrive behind another message was recorded nowhere.

    What is settled here is the LEGACY card state — ``Client.wa_opted_out`` and
    the queued marketing jobs — which ``message_planner``, the outbox worker and
    every campaign path still read. It is therefore not derived from the command
    any more. It is derived from the durable consent decision, which
    ``process_one_event`` has already committed before this transaction opened:

    * the ledger refuses this address → the card refuses, converging a card that
      disagreed without restamping one that already agreed;
    * the ledger has PROVEN an opt-in → the card is cleared;
    * the ledger has no row for this address → the historical behaviour of the
      command stands. Nothing has been recorded about this number, so there is
      no authoritative answer to follow, and refusing to clear a card here would
      strand everybody whose only refusal predates this phase.

    The defect this closes: ``opted_out = cmd == "stop"`` cleared the card for
    ANY start, including one the ledger had just refused as unverified or as
    older than the refusal it would lift. The ledger said opted_out, the card
    said sendable, and the card is what the senders read.

    STOP wins inside one delivery when the ledger has nothing recorded for that
    address. Two commands from one person in one payload have no provable order
    between them as far as THIS projection can tell — Meta's timestamps are
    whole seconds and the array order is not a guarantee — so with no
    authoritative answer the refusal is taken, which is the same asymmetry the
    ledger applies and the same direction of error: an unnecessary opt-out costs
    one unsent marketing message. Where the ledger HAS an answer, it decides,
    and it decides by event time rather than by precedence.

    What the customer is told is a separate question, answered by
    ``CommandProjection.command`` and ``agreed``: the acknowledgement describes
    the state that settled, and only when one of this delivery's accepted
    messages asked for that state. Taking it from the first message in the
    payload was its own defect — a delivery of [START, STOP] leaves somebody
    opted out and used to confirm a subscription to them.
    """
    locked_ids: set[int] | None = None
    locked_job_ids: set[int] | None = None
    effective: dict[str, str] = {}
    requested: dict[str, set[str]] = {}
    for phone, cmd in commands:
        if cmd not in ("stop", "start") or not phone:
            continue
        requested.setdefault(phone, set()).add(cmd)
        if effective.get(phone) == "stop":
            continue
        effective[phone] = cmd

    if serialised:
        # Everything this projection will touch, locked before the consent read:
        # CARD ROWS first, by
        # ascending id, then queued marketing JOBS by id, then every consent
        # address, sorted. This applies to START too: the ledger can refuse it.
        #
        # Both halves were defects. Without the address locks there was a window
        # after the last read of the ledger: the historical projection could
        # commit a newer STOP while this transaction still had an older
        # permission in flight, and the commit order then decided whether the
        # card contradicted the ledger. Re-reading could not close it, because
        # the gap is between the last read and the COMMIT. Without a fixed order
        # over the card rows, two deliveries naming the same people in different
        # orders — [STOP A, STOP B, STOP C] against [STOP B, STOP A] — each held
        # what the other was waiting for; PostgreSQL aborted one, and ordinary
        # inbound has no recovery pass, so the addresses only that delivery
        # mentioned were left with the ledger refusing and the card sendable.
        #
        # Card writers finish their business/job writes before taking consent.
        # A record reassignment can touch a job of another matching card that
        # this projection holds. Taking that job only after consent would leave
        # the projection waiting for the writer's job and the writer waiting
        # for consent. Wait for all jobs here, while consent is still free.
        #
        # The writes below touch only the card/job ids locked here. A broader
        # UPDATE after consent could discover a new row and recreate the cycle.
        #
        # A card that starts matching after the read is covered by its writer's
        # final consent section: that writer converges the flag atomically with
        # the card change. Re-reading the set here would not close later arrivals.
        locked_ids = await _card_ids_matching(session, effective, lock=True)
        locked_job_ids = await _marketing_job_ids_matching(session, effective)
        await lock_consent_addresses(session, effective)

    results: dict[str, CommandProjection] = {}
    for phone, cmd in effective.items():
        results[phone] = await _project_ledger_onto_card(
            session,
            phone=phone,
            cmd=cmd,
            requested=requested.get(phone, {cmd}),
            serialised=serialised,
            card_ids=locked_ids,
            job_ids=locked_job_ids,
        )
    return results


def _phone_set(phones: Collection[str]) -> list[str]:
    return sorted({variant for phone in phones for variant in _phone_variants(phone)})


async def _card_ids_matching(session: AsyncSession, phones: Collection[str], *, lock: bool) -> set[int]:
    """The card rows these addresses match right now, optionally locking them.

    ``lock=True`` is the first step of the projection's protocol: one statement
    for the whole set, in ascending id order, so two transactions touching
    overlapping people always queue rather than cross. A plain read takes no
    row locks. Writers of cards that start matching later converge their own
    flags before committing; the projection writes only its locked set.
    """
    variants = _phone_set(phones)
    if not variants:
        return set()
    statement = select(Client.id).where(Client.phone_e164.in_(variants)).order_by(Client.id.asc())
    if lock:
        # Only consent flags are written. NO KEY UPDATE still excludes phone
        # and flag writers, but lets an in-flight Outbox insert prove its FK.
        # FOR UPDATE would make that insert wait here while its job is held,
        # closing a cycle through a booking planner waiting for that same job.
        statement = statement.with_for_update(key_share=True)
    return {int(value) for value in (await session.scalars(statement)).all()}


async def _marketing_job_ids_matching(session: AsyncSession, phones: Collection[str]) -> set[int]:
    """Lock this delivery's queued marketing jobs before any consent lock.

    The subquery reads card ids without locking additional card rows. Only the
    selected job ids may be cancelled later, with current scope/status checks.
    Jobs appearing after this read remain subject to the committed card veto
    and the outbox's check; they cannot be locked here after consent is taken.
    """
    variants = _phone_set(phones)
    if not variants:
        return set()
    client_ids = select(Client.id).where(Client.phone_e164.in_(variants))
    statement = (
        select(MessageJob.id)
        .where(MessageJob.client_id.in_(client_ids))
        .where(MessageJob.status == "queued")
        .where(MessageJob.job_type.in_(MARKETING_JOB_TYPES))
        .order_by(MessageJob.id.asc())
        .with_for_update()
    )
    return {int(value) for value in (await session.scalars(statement)).all()}


# How many times an UNSERIALISED projection re-derives itself when the ledger
# moves under it. Only the direct in-transaction path uses more than one: under
# the locks nothing can move, so one pass is the whole story.
_PROJECTION_ATTEMPTS: Final = 3


async def _project_ledger_onto_card(
    session: AsyncSession,
    *,
    phone: str,
    cmd: str,
    requested: Collection[str] = (),
    serialised: bool = False,
    card_ids: Collection[int] | None = None,
    job_ids: Collection[int] | None = None,
) -> CommandProjection:
    """Derive one address's legacy card state from the ledger and write it.

    The race this has to close, in order: a START's handler reads ``opted_in``;
    a newer STOP is decided and committed by somebody else; the handler writes
    ``False`` anyway. The ledger refused and the flag every marketing path reads
    said sendable.

    ``serialised`` is how that is closed, and it is the only way it can be. The
    caller holds this address's consent lock and this person's card rows for the
    whole transaction, so no decision about them can be made until it commits:
    one read, one write, nothing in between and nothing after. A re-read cannot
    substitute, because the window that was left was between the last read and
    the COMMIT — a newer STOP committing there decided the outcome by commit
    order alone.

    Without ``serialised`` — the direct in-transaction path, whose caller goes
    on to acknowledge the customer over the network and therefore may hold no
    consent lock — the write instead carries its premise (``expect_ledger``) and
    the answer is derived again if the ledger moved. That narrows the window to
    "nothing stale is ever written" but cannot make the pair atomic, which is
    why ``process_one_event`` does not use it.
    """
    state = LedgerState(None)
    wanted_out = cmd == "stop"
    asked_for = set(requested) or {cmd}
    for _attempt in range(1 if serialised else _PROJECTION_ATTEMPTS):
        state = await ledger_state(session, phone=phone)
        if state.refuses:
            opted_out, settled_command = True, "stop"
        elif state.permits:
            opted_out, settled_command = False, "start"
        else:
            # Nothing recorded about this number, so there is no authoritative
            # answer to follow and the command's historical behaviour stands.
            # Refusing to clear a card here would strand everybody whose only
            # refusal predates this phase.
            opted_out, settled_command = wanted_out, cmd
        # Two different questions, and conflating them is what produced a
        # positive acknowledgement for a refusal. The first decides whether the
        # audit fields on the card may be restamped: only a card that disagrees
        # with the ledger is converged, because ``wa_opted_out_at`` and
        # ``wa_opt_out_reason`` describe when and why somebody refused. The
        # second decides whether anything may be confirmed to the customer.
        matches_command = opted_out == wanted_out
        agreed = settled_command in asked_for

        affected = await _set_opt_out(
            session,
            phone_e164=phone,
            opted_out=opted_out,
            reason=f"wa:{cmd}" if matches_command else "wa:consent_ledger",
            only_when_unset=not matches_command,
            expect_ledger=state,
            card_ids=card_ids,
        )
        if not serialised:
            settled = await ledger_state(session, phone=phone)
            if (settled.state, settled.consent_version) != (state.state, state.consent_version):
                continue

        canceled = await _cancel_marketing_jobs(session, phone_e164=phone, job_ids=job_ids) if opted_out else 0
        return CommandProjection(
            command=settled_command,
            ledger_state=state.state,
            opted_out=opted_out,
            clients_updated=affected,
            jobs_canceled=canceled,
            agreed=agreed,
            refusal_reason=None if agreed else (state.last_refused_start_reason or "consent_ledger_disagrees"),
        )

    # The ledger is still moving. Nothing stale was written, the newer
    # decision's own projection has already written the newer answer, and this
    # command is reported as not honoured — which also means no acknowledgement,
    # because what we would be confirming is no longer known to be true.
    logger.warning("Consent state kept moving while projecting %s for one address", cmd)
    return CommandProjection(
        command="stop" if state.refuses else cmd,
        ledger_state=state.state,
        opted_out=state.refuses,
        clients_updated=0,
        jobs_canceled=0,
        agreed=False,
        refusal_reason="consent_state_changed",
    )


async def project_inbound_commands(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    event_id: int,
) -> dict[str, CommandProjection]:
    """Project one event's consent answers onto the legacy cards. Own transaction.

    Called by ``process_one_event`` right after the durable consent write and
    BEFORE the event transaction opens, for the same reason the consent write is
    there: the projection then survives an acknowledgement that fails, a
    Chatwoot outage, an unhandled exception in the handler and the process
    dying. It used to live inside the event transaction, so any of those rolled
    the card flags back while the ledger kept its decision.

    No HTTP, no acknowledgement, no message, no Chatwoot call. That is what lets
    it be a transaction of its own in the first place.

    An event with no receipts keeps the historical contract: the commands come
    from the parsed payload, exactly as this worker read them before the
    receipts existed.

    One transaction, once. There is no retry loop and nothing to be left
    unsettled: the set of card rows this transaction writes is the set it
    locked, and a card that starts matching later carries the refusal from its
    own writer rather than waiting for a projection to come back for it. An
    earlier version restarted the whole transaction when that set moved, which
    could run out of attempts and then leave every address in the delivery —
    including the ones whose cards never moved — with the ledger refusing and
    the card flag saying sendable.
    """
    async with session_maker() as session:
        async with session.begin():
            event = (
                await session.execute(select(WhatsAppEvent).where(WhatsAppEvent.id == event_id))
            ).scalar_one_or_none()
            if event is None:
                return {}
            payload = event.payload or {}
            if not isinstance(payload, dict):
                return {}
            if _is_chatwoot_origin(event, payload):
                # A mirror of a message Meta already delivered is the SAME
                # message. Applying it twice would double a refusal and give a
                # mirrored START a second attempt at undoing one.
                return {}
            commands = await _inbound_commands(session, event, _extract_actions(payload))
            if not commands:
                return {}
            # Serialised: this transaction makes no external call, so it can
            # hold the consent locks from the first read to the commit.
            return await _apply_inbound_command_flags(session, commands, serialised=True)


def _ack_text(cmd: str) -> str:
    if cmd == "stop":
        return "Sie haben sich von Marketing-Nachrichten abgemeldet. Um wieder zu abonnieren, senden Sie START."

    return "Sie sind wieder angemeldet und erhalten Marketing-Nachrichten. Um sich abzumelden, senden Sie STOP."


# How long a reservation NOBODY EVER BEGAN may sit before an ordinary claim may
# take it again. Deliberately far beyond the continuation's own gap: a worker
# walking a batch holds no lock on the events it has not reached, so this number
# is the only thing standing between an ordinary claim and a live worker's tail.
# See :func:`lock_next_batch` for why being wrong about it cannot cost
# exactly-once.
_ABANDONED_RESERVATION_SEC: Final[int] = 900


async def lock_next_batch(
    session: AsyncSession,
    batch_size: int,
) -> Sequence[WhatsAppEvent]:
    """Reserve the next events for this worker run, oldest webhook first.

    A reservation is not a start. The whole batch moves to ``processing`` in
    this one transaction and is then walked one event at a time, so
    ``processing`` says only that this run owns the event; ``processing_claimed_at``
    is that ownership, and ``processing_started_at`` — written by
    :func:`begin_event_processing` — is the separate fact that a worker has
    begun the event itself.

    The second branch is what keeps a reservation from becoming a grave. A
    worker that dies between reserving a batch and reaching one of its events
    leaves that event in ``processing`` with nothing begun, and nothing else
    looks at it: the first branch takes only ``received``, and
    ``recover_stale_processing_events`` is scoped in SQL to operator-relay
    payloads. So such a reservation is claimed again once it is old enough that
    the worker holding it is gone, and the ordinary handler then does the whole
    webhook in its own order — which is the only thing that can, since the clip
    arrived with a text nobody has forwarded yet.

    It is deliberately NOT a general replay of arbitrary webhooks:

    * only Meta-origin deliveries CARRYING AN INBOUND VIDEO are re-claimed,
      which is the delivery shape this pass exists for;
    * only reservations nobody ever began, so no acknowledgement, no Chatwoot
      message and no consent decision can be repeated by it — the event's start
      is committed before any of those happen;
    * and ``_ABANDONED_RESERVATION_SEC`` later, far beyond the continuation's
      own gap, because a worker walking a long batch holds no lock on the rows
      it has not reached and this number is the only thing keeping an ordinary
      claim off a live worker's tail. Being wrong about it costs ORDER between
      two webhooks, never exactly-once: that is decided by
      :func:`begin_event_processing`, which exactly one of the two workers wins.
    """
    claimed_at = utcnow()
    stmt = (
        select(WhatsAppEvent)
        .where(
            or_(
                WhatsAppEvent.status == "received",
                and_(
                    WhatsAppEvent.status == "processing",
                    WhatsAppEvent.processing_started_at.is_(None),
                    WhatsAppEvent.processing_claimed_at.is_not(None),
                    WhatsAppEvent.processing_claimed_at < claimed_at - timedelta(seconds=_ABANDONED_RESERVATION_SEC),
                    WhatsAppEvent.dedupe_key.like("wa:%"),
                    PAYLOAD_CARRIES_AN_INBOUND_VIDEO,
                ),
            )
        )
        .order_by(WhatsAppEvent.received_at.asc())
        .limit(batch_size)
        .with_for_update(skip_locked=True)
    )
    res = await session.execute(stmt)
    events = list(res.scalars().all())

    for event in events:
        event.status = "processing"
        event.processing_claimed_at = claimed_at

    return events


async def begin_event_processing(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    event_id: int,
    started_at: datetime,
) -> bool:
    """Take the right to process ONE event, in a transaction of its own.

    Committed FIRST, before this event's consent write, before any Chatwoot
    message and before any acknowledgement, and that order is the contract. Two
    things depend on it:

    * a stop anywhere after it can never make the event look unbegun again. The
      event transaction rolls back and the row keeps ``processing`` with this
      stamp — which is what the inbound-media continuation reads, and what keeps
      an ordinary claim from taking the webhook back and answering a customer's
      STOP a second time;
    * it is the RIGHT to process, not a note about it. A reservation that was
      handed back and claimed again is held by two worker runs at once — the one
      that died is gone, but a live worker walking a long batch is not — and the
      conditional update is what makes exactly one of them do the work. The row
      lock serialises them; the loser is told to leave the event alone.

    A row nobody ever reserved is never refused. ``processing_claimed_at`` NULL
    means this event did not come out of :func:`lock_next_batch` — a direct
    caller, an operator re-running one event — and such a caller is not racing
    anybody; refusing it would turn a deliberate re-run into silence.
    """
    async with session_maker() as session:
        async with session.begin():
            won = (
                await session.execute(
                    update(WhatsAppEvent)
                    .where(
                        WhatsAppEvent.id == event_id,
                        or_(
                            WhatsAppEvent.processing_started_at.is_(None),
                            WhatsAppEvent.processing_claimed_at.is_(None),
                            WhatsAppEvent.processing_started_at < WhatsAppEvent.processing_claimed_at,
                        ),
                    )
                    .values(processing_started_at=started_at)
                    .returning(WhatsAppEvent.id)
                )
            ).first()
    return won is not None


def _extract_actions(payload: dict[str, Any]) -> list[dict[str, Any]]:
    actions: list[dict[str, Any]] = []

    for entry in list_or_empty(payload.get("entry")):
        if not isinstance(entry, dict):
            continue

        for change in list_or_empty(entry.get("changes")):
            if not isinstance(change, dict):
                continue

            value = change.get("value") or {}
            if not isinstance(value, dict):
                continue

            metadata = value.get("metadata") or {}
            if not isinstance(metadata, dict):
                metadata = {}

            # Normalise to str|None at the boundary: the action dict flows into
            # SQL lookups, logs and stored meta, none of which may see a
            # dict/list/number here.
            phone_number_id = nonempty_str(metadata.get("phone_number_id"))

            for msg in list_or_empty(value.get("messages")):
                if not isinstance(msg, dict):
                    continue

                text = _extract_message_text(msg)
                cmd = _parse_command(text)

                phone = _norm_phone(msg.get("from"))
                if phone is None:
                    continue

                # Inbound reaction: a first-class action, not free text.  Meta
                # sends type="reaction" with reaction.emoji (empty when the
                # client removes the reaction) and reaction.message_id (the
                # wamid of the reacted-to message).  Handled before any text /
                # command logic so an emoji never flows into STOP/START/promo.
                if msg.get("type") == "reaction":
                    reaction = msg.get("reaction")
                    if not isinstance(reaction, dict):
                        reaction = {}
                    emoji = reaction.get("emoji")
                    actions.append(
                        {
                            "kind": "reaction",
                            "cmd": None,
                            "phone_e164": phone,
                            "phone_number_id": phone_number_id,
                            "text": emoji or "",
                            "reaction_emoji": emoji,
                            "reaction_target_provider_message_id": _normalize_reply_context_id(
                                reaction.get("message_id")
                            ),
                            "whatsapp_message_id": _normalize_reply_context_id(msg.get("id")),
                        }
                    )
                    continue

                # Native WhatsApp reply: context.id is the wamid of the
                # message the client replied to.
                context = msg.get("context")
                if not isinstance(context, dict):
                    context = {}

                # Inbound audio: a first-class action, like a reaction, and for
                # the same reason — it has no text at all, so everything below
                # would read it as an empty message and drop it. That is
                # literally what used to happen: the event was marked processed
                # with no Chatwoot message and no conversation, and the
                # recording was simply never shown to anybody.
                #
                # `voice` is NOT required. Meta sets it on a recorded voice note
                # and omits it for an audio file picked from the gallery; both
                # are the customer sending audio, and both have to arrive.
                if msg.get("type") == "audio":
                    audio = mapping_or_empty(msg.get("audio"))
                    actions.append(
                        {
                            "kind": "audio",
                            "cmd": None,
                            "phone_e164": phone,
                            "phone_number_id": phone_number_id,
                            "text": "",
                            "media_id": nonempty_str(audio.get("id")),
                            "media_mime_type": nonempty_str(audio.get("mime_type")),
                            "media_voice": audio.get("voice") is True,
                            "reply_to_provider_message_id": _normalize_reply_context_id(context.get("id")),
                            "whatsapp_message_id": _normalize_reply_context_id(msg.get("id")),
                        }
                    )
                    continue

                # Inbound video: the same first-class treatment as audio, and
                # before the text branches for the same reason. A clip has no
                # text of its own, so `extract_message_text` answers `""` for
                # `type: "video"` and every branch below would read it as an
                # empty message and drop the file — which is exactly what the
                # production event of 9 December did: processed, with no
                # Chatwoot message and no conversation.
                #
                # The CAPTION is carried as its own field and never as `text`.
                # It is the operator-visible body of the attachment, not a
                # message from the customer to the bot: a clip captioned "STOP"
                # is a clip, and routing it through `cmd` would withdraw the
                # customer's marketing consent because of a word they wrote
                # under a video. `cmd` is pinned to None here so that stays
                # true even if `extract_message_text` ever learns to read
                # captions.
                if msg.get("type") == "video":
                    video = mapping_or_empty(msg.get("video"))
                    actions.append(
                        {
                            "kind": "video",
                            "cmd": None,
                            "phone_e164": phone,
                            "phone_number_id": phone_number_id,
                            "text": "",
                            "media_id": nonempty_str(video.get("id")),
                            "media_mime_type": nonempty_str(video.get("mime_type")),
                            "media_caption": video.get("caption"),
                            "reply_to_provider_message_id": _normalize_reply_context_id(context.get("id")),
                            "whatsapp_message_id": _normalize_reply_context_id(msg.get("id")),
                        }
                    )
                    continue

                actions.append(
                    {
                        "cmd": cmd,
                        "phone_e164": phone,
                        "phone_number_id": phone_number_id,
                        "text": text,
                        "reply_to_provider_message_id": _normalize_reply_context_id(context.get("id")),
                        "whatsapp_message_id": _normalize_reply_context_id(msg.get("id")),
                    }
                )

    return actions


def _delivery_retry_delay_seconds(attempt: int) -> int:
    if attempt < 1:
        attempt = 1
    if attempt > len(_DELIVERY_RETRY_DELAYS_SECONDS):
        return _DELIVERY_RETRY_DELAYS_SECONDS[-1]
    return _DELIVERY_RETRY_DELAYS_SECONDS[attempt - 1]


def _extract_statuses(payload: dict[str, Any], event: WhatsAppEvent) -> list[dict[str, Any]]:
    # A timestamp outside the skew tolerance at ingress stays unproven, even
    # when the ordinary worker or the journal processes it much later.
    received_at = getattr(event, "received_at", None)
    return extract_statuses(payload, observed_at=received_at or utcnow())


def _classify_delivery_failure(status: dict[str, Any]) -> str:
    if not status.get("provider_message_id"):
        return "permanent"

    code = status.get("error_code")
    try:
        code_int: int | None = int(code) if code is not None else None
    except (TypeError, ValueError):
        code_int = None

    title = str(status.get("error_title") or "").lower()
    message = str(status.get("error_message") or "").lower()
    details = str(status.get("error_details") or "").lower()
    combined = " ".join(part for part in (title, message, details) if part)

    if code_int == 10:
        if any(kw in combined for kw in _PERMANENT_DELIVERY_CODE_10_KEYWORDS):
            return "permanent"
        if any(kw in combined for kw in _TRANSIENT_DELIVERY_FAILURE_KEYWORDS):
            return "retryable"
        return "permanent"

    if code_int in _TRANSIENT_DELIVERY_ERROR_CODES:
        return "retryable"
    if code_int in _PERMANENT_DELIVERY_ERROR_CODES:
        return "permanent"

    if any(kw in combined for kw in _PERMANENT_DELIVERY_FAILURE_KEYWORDS):
        return "permanent"
    if any(kw in combined for kw in _TRANSIENT_DELIVERY_FAILURE_KEYWORDS):
        return "retryable"

    return "unknown_retryable_bounded"


def _is_retryable_delivery_failure(status: dict[str, Any]) -> bool:
    return _classify_delivery_failure(status) != "permanent"


def _sanitize_delivery_detail(value: Any, limit: int = 300) -> str | None:
    if value is None:
        return None
    text = " ".join(str(value).split())
    if not text:
        return None
    if len(text) > limit:
        text = text[:limit] + "..."
    return text


def _copy_outbox_meta(outbox: OutboxMessage) -> dict[str, Any]:
    return dict(outbox.meta) if isinstance(outbox.meta, dict) else {}


def _mark_outbox_delivery_failed(outbox: OutboxMessage, status: dict[str, Any], reason: str) -> None:
    code = status.get("error_code")
    title = status.get("error_title")
    details = _sanitize_delivery_detail(status.get("error_details"))
    provider_message_id = status.get("provider_message_id")

    outbox.status = "failed"
    bits = " ".join(
        bit for bit in (f"code={code}" if code is not None else "", f"title={title}" if title else "") if bit
    )
    outbox.error = f"WA delivery failed {bits}".strip()

    meta = _copy_outbox_meta(outbox)
    meta["delivery_failed"] = True
    meta["delivery_failed_at"] = utcnow().isoformat()
    meta["delivery_failed_code"] = code
    meta["delivery_failed_title"] = title
    meta["delivery_failed_details"] = details
    meta["delivery_failed_provider_message_id"] = provider_message_id
    meta["delivery_failed_reason"] = reason
    outbox.meta = meta


def _mark_stale_failed_after_success(outbox: OutboxMessage, status: dict[str, Any]) -> None:
    meta = _copy_outbox_meta(outbox)
    meta["stale_failed_after_success"] = True
    meta["stale_failed_code"] = status.get("error_code")
    meta["stale_failed_title"] = status.get("error_title")
    meta["stale_failed_at"] = utcnow().isoformat()
    outbox.meta = meta


async def _find_outbox_by_provider_message_id(
    session: AsyncSession,
    provider_message_id: str,
) -> OutboxMessage | None:
    stmt = (
        select(OutboxMessage)
        .where(OutboxMessage.provider_message_id == provider_message_id)
        .order_by(OutboxMessage.id.desc())
        .limit(1)
    )
    return (await session.execute(stmt)).scalars().first()


async def _should_ignore_failed_after_success(
    session: AsyncSession,
    outbox: OutboxMessage,
    chain: StatusRetryChain,
) -> bool:
    if outbox.status in _SUCCESSFUL_DELIVERY_STATUSES:
        return True

    from altegio_bot.workers.outbox_worker import _delivery_retry_chain_has_success

    return await _delivery_retry_chain_has_success(session, chain.original_outbox_id)


def _record_status_retry_chain_refusal(outbox: OutboxMessage, reason: str) -> None:
    meta = _copy_outbox_meta(outbox)
    meta["delivery_retry_chain_refused"] = True
    meta["delivery_retry_chain_refusal_reason"] = reason
    meta["delivery_retry_chain_refused_at"] = utcnow().isoformat()
    outbox.meta = meta


async def _cancel_queued_delivery_retry_jobs_for_chain(
    session: AsyncSession,
    original_outbox_id: int,
    reason: str,
) -> tuple[int, bool]:
    """Cancel the chain's own queued retries after the message landed.

    Returns ``(canceled_count, saw_unproven_candidates)``.

    Only PROVEN members are cancelled. A bulk ``UPDATE`` over the dedupe prefix
    would also hit rows that merely carry the chain's name — and an unproven row
    is evidence: it has its own handling in the occupant check and the presend
    guard, both of which write a diagnostic ``last_error``. Overwriting that with
    "the original later succeeded" would erase the only record of why the row was
    rejected, and would assert a membership nobody proved.

    The candidates are read ``FOR UPDATE`` with a BLOCKING lock, not
    ``skip_locked``. A locked row is precisely the one the outbox worker is
    claiming right now — the row most urgently in need of cancelling — so
    skipping it would lose the race by design. Blocking waits for that
    transaction: either it finishes the send first, in which case PostgreSQL
    re-evaluates the ``queued`` predicate after the lock and the row drops out,
    or we win and cancel before it is claimed. Both outcomes are correct; a
    silent skip is not.
    """
    chain = await resolve_retry_chain_members(
        session,
        original_outbox_id,
        statuses=("queued",),
        for_update=True,
    )
    if chain.identity is None:
        return 0, chain.candidate_count > 0

    now = utcnow()
    canceled = 0
    for member in chain.members:
        job = member.job
        # Re-checked after the lock: the predicate was evaluated before we
        # waited for it, and the owner of the lock may have moved the row on.
        if job.status != "queued":
            continue
        job.status = "canceled"
        job.locked_at = None
        job.updated_at = now
        job.last_error = reason
        canceled += 1

    return canceled, chain.has_unproven_candidates


def _record_retry_skip(outbox: OutboxMessage, reason: str, original_outbox_id: int) -> None:
    """Audit the refusal on the outbox row. Invariant names only, never values."""
    skip_meta = _copy_outbox_meta(outbox)
    skip_meta["delivery_retry_skipped"] = True
    skip_meta["delivery_retry_skip_reason"] = reason
    skip_meta["delivery_retry_original_outbox_id"] = original_outbox_id
    outbox.meta = skip_meta


def _record_retry_slot_reclaimed(outbox: OutboxMessage, reason: str, original_outbox_id: int) -> None:
    """Audit a reclaimed slot. Distinct from a skip: the retry DID proceed."""
    meta = _copy_outbox_meta(outbox)
    meta["delivery_retry_slot_reclaimed"] = True
    meta["delivery_retry_slot_reclaim_reason"] = reason
    meta["delivery_retry_original_outbox_id"] = original_outbox_id
    outbox.meta = meta


# A job in one of these states can still be claimed and sent by the outbox
# worker. `processing` is included because stale recovery requeues it.
_SENDABLE_JOB_STATUSES = ("queued", "processing")


async def _select_retry_job_for_update(session: AsyncSession, dedupe_key: str) -> MessageJob | None:
    """Read the row occupying *dedupe_key* under a row lock.

    The lock is the point: without it the outbox worker can claim the very row
    being inspected here, and a job would be judged "not a valid retry" and sent
    in the same instant.
    """
    stmt = select(MessageJob).where(MessageJob.dedupe_key == dedupe_key).limit(1).with_for_update()
    return (await session.execute(stmt)).scalars().first()


def _neutralize_conflicting_retry(job: MessageJob, reason: str) -> bool:
    """Take a mismatching retry out of the sendable set. Returns True if changed.

    Deliberately NOT a repair: this is the branch for a row that already produced
    an ``OutboxMessage``, so a message went out under this key and rewriting the
    row would falsify the record of what was sent. It is also not deleted — the
    dedupe key is globally unique and the row is the evidence. A terminal
    historical row is left exactly as it is; only a still-sendable one is moved
    out of reach.
    """
    if job.status not in _SENDABLE_JOB_STATUSES:
        return False
    job.status = "canceled"
    job.locked_at = None
    job.updated_at = utcnow()
    job.last_error = f"Canceled: delivery retry {reason} does not match the proven chain identity"
    return True


def _occupant_claim_error(
    occupant: MessageJob,
    *,
    identity: RetryIdentity,
    original_outbox_id: int,
    attempt_number: int,
) -> str | None:
    """Return ``None`` only when *occupant* IS this exact retry, else a reason.

    The single definition of "the same retry", used by the initial locked read
    and by the lost-race re-read alike. Matching identity fields are not enough:
    a row can carry the right provider, company, record, client and job type
    while its payload points at a different chain or a different attempt. Such a
    row is a squatter on a globally unique key, and treating it as idempotent
    used to make the real retry unreachable forever — silently.
    """
    reference = resolve_retry_reference(occupant)
    if reference.reference is None:
        return reference.error or "delivery_retry_reference_unproven"
    if reference.reference.original_outbox_id != original_outbox_id:
        return "delivery_retry_outbox_reference_mismatch"
    if reference.reference.attempt_number != attempt_number:
        return "delivery_retry_attempt_mismatch"
    mismatch = identity.mismatch_field(occupant)
    if mismatch is not None:
        return f"identity_{mismatch}_mismatch"
    if occupant.job_type not in DELIVERY_RETRY_JOB_TYPES and not (
        # PR-9: review is retry-enabled for EasyWeek only, and by this point the
        # occupant's provider has been proven by `identity.mismatch_field`
        # above — so this reads a value that is already established, not a hint.
        occupant.job_type in EASYWEEK_REVIEW_JOB_TYPES
        and normalize_provider(getattr(occupant, "provider", None), default="") == PROVIDER_EASYWEEK
    ):
        return "delivery_retry_job_type_not_enabled"
    return None


async def _job_has_outbox(session: AsyncSession, job_id: int) -> bool:
    """True when the job already produced a send attempt of its own."""
    stmt = select(OutboxMessage.id).where(OutboxMessage.job_id == job_id).limit(1)
    return (await session.execute(stmt)).scalar_one_or_none() is not None


def _reclaim_retry_slot(job: MessageJob, *, identity: RetryIdentity, fields: dict[str, Any]) -> None:
    """Rewrite an unsent squatter into the canonical retry for this slot.

    Not "inventing a job": the dedupe key ``delivery_retry:<root>:<attempt>``
    belongs to this chain by construction, and every value written here is the
    identity just proven from the chain's own root. The row contributed nothing
    — it has no ``OutboxMessage``, so no message went out under it — so the only
    thing being taken is a name that was never its to hold.

    The alternative, cancelling it, leaves the key occupied and burns that
    attempt number permanently: the next callback computes the same key, finds
    the same terminal squatter, and the legitimate redelivery is lost for good.
    That is the failure this whole change exists to remove, so a slot with no
    side effect is reclaimed rather than abandoned.
    """
    for field, value in identity.as_job_fields().items():
        setattr(job, field, value)
    for field, value in fields.items():
        setattr(job, field, value)
    job.locked_at = None
    job.updated_at = utcnow()
    job.last_error = "Reclaimed: delivery retry slot normalized to the proven chain identity"


@dataclass(frozen=True)
class RetrySlotOutcome:
    """What happened to the globally unique dedupe key for one attempt."""

    job: MessageJob | None
    reason: str | None = None
    action: str = "created"  # created | idempotent | reclaimed | refused


async def _create_delivery_retry_job_idempotent(
    session: AsyncSession,
    *,
    dedupe_key: str,
    identity: RetryIdentity,
    original_outbox_id: int,
    attempt_number: int,
    **fields: Any,
) -> RetrySlotOutcome:
    occupant = await _select_retry_job_for_update(session, dedupe_key)
    if occupant is None:
        job = MessageJob(dedupe_key=dedupe_key, **identity.as_job_fields(), **fields)
        try:
            async with session.begin_nested():
                session.add(job)
                await session.flush()
        except IntegrityError:
            # Lost the race for the unique key. The winner is judged by exactly
            # the same rule as a row found by the initial locked read.
            occupant = await _select_retry_job_for_update(session, dedupe_key)
            if occupant is None:
                return RetrySlotOutcome(job=None, reason="delivery_retry_slot_vanished", action="refused")
        else:
            return RetrySlotOutcome(job=job, action="created")

    reason = _occupant_claim_error(
        occupant,
        identity=identity,
        original_outbox_id=original_outbox_id,
        attempt_number=attempt_number,
    )
    if reason is None:
        # Genuinely idempotent: the same callback arriving twice. Leave the
        # existing job exactly as it is — no restart, no reschedule, no second row.
        return RetrySlotOutcome(job=occupant, action="idempotent")

    if await _job_has_outbox(session, int(occupant.id)):
        _neutralize_conflicting_retry(occupant, reason)
        return RetrySlotOutcome(job=None, reason=reason, action="refused")

    _reclaim_retry_slot(occupant, identity=identity, fields=fields)
    return RetrySlotOutcome(job=occupant, reason=reason, action="reclaimed")


def _extract_status_updates(
    payload: dict[str, Any],
) -> list[dict[str, Any]]:
    """Extract delivery status events from a Meta WhatsApp payload.

    Returns a list of dicts with keys: wamid, status, timestamp, raw.
    Only includes entries whose status is in _WA_HANDLED_STATUSES.
    """
    updates: list[dict[str, Any]] = []

    for entry in list_or_empty(payload.get("entry")):
        if not isinstance(entry, dict):
            continue

        for change in list_or_empty(entry.get("changes")):
            if not isinstance(change, dict):
                continue

            value = change.get("value") or {}
            if not isinstance(value, dict):
                continue

            for st in list_or_empty(value.get("statuses")):
                if not isinstance(st, dict):
                    continue

                wamid = st.get("id")
                status = st.get("status")
                timestamp = st.get("timestamp")

                if not wamid or not status:
                    continue

                if status not in _WA_HANDLED_STATUSES:
                    continue

                updates.append(
                    {
                        "wamid": str(wamid),
                        "status": str(status),
                        "timestamp": timestamp,
                        "raw": st,
                    }
                )

    return updates


async def _campaign_run_ids_for_outbox_ids(
    session: AsyncSession,
    updated_outbox_ids: list[int],
) -> list[int]:
    if not updated_outbox_ids:
        return []

    cr_stmt = (
        select(CampaignRecipient.campaign_run_id)
        .where(
            or_(
                CampaignRecipient.outbox_message_id.in_(updated_outbox_ids),
                CampaignRecipient.followup_outbox_id.in_(updated_outbox_ids),
            )
        )
        .distinct()
    )
    cr_res = await session.execute(cr_stmt)
    return [int(r) for r in cr_res.scalars().all()]


async def _advance_followup_statuses(
    session: AsyncSession,
    outbox_id_to_new_status: dict[int, str],
) -> None:
    fu_status_ids = [oid for oid, st in outbox_id_to_new_status.items() if st in {"delivered", "read"}]
    if not fu_status_ids:
        return

    fu_stmt = select(CampaignRecipient).where(CampaignRecipient.followup_outbox_id.in_(fu_status_ids))
    fu_res = await session.execute(fu_stmt)
    for recipient in fu_res.scalars().all():
        fu_oid = recipient.followup_outbox_id
        if fu_oid is None:
            continue
        new_followup = outbox_id_to_new_status.get(int(fu_oid))
        if new_followup == "read":
            recipient.followup_status = "read"
        elif new_followup == "delivered" and recipient.followup_status != "read":
            recipient.followup_status = "delivered"


async def _apply_voucher_delivery_status(session: AsyncSession, provider_message_id: str, kind: str) -> bool:
    """Record a delivered/read callback for the §36 voucher delivery canary.

    Returns whether this callback belonged to the canary. It runs inside the
    caller's session and transaction rather than opening its own: two
    connections racing over the same rows in one logical batch is exactly the
    problem the row lock exists to prevent.

    A callback for any other message returns ``False`` immediately.
    """
    from altegio_bot.campaigns.easyweek_voucher_delivery import ledger as voucher_delivery_ledger

    result = await voucher_delivery_ledger.apply_webhook_transition(
        session,
        provider_message_id=provider_message_id,
        status=kind,
    )
    if result.applied:
        logger.info("status_webhook: voucher delivery canary advanced to %s", kind)
        return True
    # A refused write is either "not ours" — fall through to the ordinary path —
    # or "ours, and already at or past this status", which is handled and done.
    return result.snapshot.provider_message_id == provider_message_id


async def _apply_manual_voucher_status(session: AsyncSession, provider_message_id: str, kind: str) -> bool:
    """Record a delivered/read callback for the §37.2 manual voucher canary.

    The same contract as its §36 sibling and for the same reason: that canary
    has no ``OutboxMessage`` either, so a callback naming its message id would
    otherwise fall through to a lookup that finds nothing and be dropped.

    Returns whether this callback belonged to that canary. It runs inside the
    caller's session and transaction; a callback for any other message returns
    ``False`` immediately and falls through to the ordinary path.
    """
    from altegio_bot.campaigns.easyweek_manual_voucher import ledger as manual_voucher_ledger

    result = await manual_voucher_ledger.apply_webhook_transition(
        session,
        provider_message_id=provider_message_id,
        status=kind,
    )
    if result.applied:
        logger.info("status_webhook: manual voucher canary advanced to %s", kind)
        return True
    # A refused write is either "not ours" — fall through — or "ours, and
    # already at or past this status", which is handled and done.
    return result.reason != manual_voucher_ledger.RECORD_MISSING_ROW


async def _apply_voucher_batch_status(session: AsyncSession, provider_message_id: str, kind: str) -> bool:
    """Record a delivered/read callback for the §41 voucher snapshot batch.

    The same contract as its two siblings and for the same reason: a batch slot
    has no ``OutboxMessage`` either, so a callback naming its message id would
    otherwise fall through to a lookup that finds nothing and be dropped.

    Returns whether this callback belonged to that batch. It runs inside the
    caller's session and transaction; a callback for any other message returns
    ``False`` immediately and falls through to the ordinary path.
    """
    from altegio_bot.campaigns.easyweek_voucher_batch import ledger as voucher_batch_ledger

    result = await voucher_batch_ledger.apply_webhook_transition(
        session,
        provider_message_id=provider_message_id,
        status=kind,
    )
    if result.applied:
        logger.info("status_webhook: voucher snapshot batch advanced to %s", kind)
        return True
    # A refused write is either "not ours" — fall through — or "ours, and
    # already at or past this status", which is handled and done.
    return result.reason != voucher_batch_ledger.RECORD_MISSING_ROW


async def _apply_voucher_production_status(
    session: AsyncSession,
    provider_message_id: str,
    kind: str,
    *,
    event: WhatsAppEvent | None = None,
    status: dict[str, Any] | None = None,
) -> bool:
    """Record a delivered/read callback for the §42 production voucher mailing.

    The same contract as its three siblings and for the same reason: a
    production slot has no ``OutboxMessage`` either, so a callback naming its
    message id would otherwise fall through to a lookup that finds nothing and
    be dropped.

    Deliberately NOT behind the §42 fence. ``delivered`` and ``read`` are facts
    about messages that have already been sent; dropping them because an
    operator has since closed the fence would silently corrupt the record of a
    mailing that really happened — and the fence exists to stop NEW effects, not
    to stop the truth arriving about old ones.

    The provider message id is unique table-wide across every mailing this
    phase has run, so this resolves to exactly one slot of exactly one batch.

    Returns whether this callback belonged to that phase. It runs inside the
    caller's session and transaction; a callback for any other message returns
    ``False`` immediately and falls through to the ordinary path.
    """
    from altegio_bot.campaigns.easyweek_voucher_production import delivery_evidence
    from altegio_bot.campaigns.easyweek_voucher_production import ledger as voucher_production_ledger

    # §46.3's binding protocol, and the lock comes FIRST — ahead of the lookup,
    # in the one global order (message → header → item) that
    # ``record_item_outcome`` also takes. The gap this closes is between "no slot
    # owns this identifier" and keeping the callback for later: an acceptance
    # committing in that gap would bind nothing and the callback would stay
    # unbindable for ever. Held for the rest of this unit of work, which is why
    # the keeper below needs no lock of its own.
    #
    # Taken for every delivered/read callback, including one that turns out to
    # belong to an ordinary campaign message. It is an advisory lock on that one
    # identifier, so two different messages never wait for each other.
    await delivery_evidence.lock_message_identity(session, provider_message_id)
    result = await voucher_production_ledger.apply_webhook_transition(
        session,
        provider_message_id=provider_message_id,
        status=kind,
        whatsapp_event_id=event.id if event is not None else None,
    )
    # A refused write is either "not ours" — fall through — or "ours, and
    # already at or past this status", which is handled and done.
    ours = result.applied or result.reason != voucher_production_ledger.RECORD_MISSING_ROW
    if result.applied:
        logger.info("status_webhook: voucher production mailing advanced to %s", kind)
    # §46.3: the slot's status is the mailing's own record and is applied above
    # whatever else is true, and it only ever moves forward. What a LATER send
    # may rest on is the proof beside it — the verified signature and the frozen
    # route — and that is a fact about THIS callback, not about the rank the
    # slot happens to sit at.
    #
    # So the two are asked separately, for every callback whose exact message id
    # belongs to this slot. Asking for the proof only when the status moved tied
    # them together: a signed `delivered`, on the frozen route, arriving after an
    # unproven `read` had already walked the slot to the higher rank, was refused
    # by the monotonicity rule and discarded WITH its proof — so §46.3's
    # precedence never ran and the slot kept asserting a delivery failure about a
    # message Meta had signed for. The rank still does not move backwards, and an
    # unproven callback still proves nothing: a `read` that cannot be verified
    # does not become a proven one by being recorded here, because
    # ``record_status_receipt`` refuses it on its own terms.
    if ours and status is not None:
        receipt = await delivery_evidence.record_status_receipt(
            session,
            status=status,
            kind=kind,
            whatsapp_event_id=int(event.id) if event is not None else None,
            signature_verified=_event_authenticity_verified(event),
        )
        if not receipt.stored:
            logger.info(
                "status_webhook: voucher production %s status left no §46.3 proof (%s)",
                kind,
                receipt.reason,
            )
    return ours


def _event_authenticity_verified(event: WhatsAppEvent | None) -> bool:
    """Was this delivery's signature actually checked by the ingress?

    Read from what the ingress wrote down and from nothing else. Deliberately
    NOT re-derived from ``settings.meta_app_secret``: the secret may have been
    configured after the event arrived, the signature header is stripped from
    the stored copy on purpose, and a check that was never performed must not
    become "verified" because one is configured now (§46.4.7).

    An event this process has no row for, and every row written before this
    phase existed, is unverified. The absence of a recorded check is not a check.
    """
    if event is None:
        return False
    return getattr(event, "inbound_authenticity", None) == INBOUND_AUTHENTICITY_SIGNED


async def _apply_voucher_production_failure(
    session: AsyncSession,
    event: WhatsAppEvent | None,
    status: dict[str, Any],
) -> bool:
    """Record a proven ``failed`` callback for the §42 production mailing.

    The fifth hook, and the first one for ``failed``. Until now a failure about
    a production slot reached the ordinary ``OutboxMessage`` lookup, found
    nothing — those slots have no outbox row by design — and was logged and
    dropped, so §46.3's "proven delivery failure" group had no evidence behind
    it at all.

    Returning ``True`` means this callback belonged to the phase and has been
    accounted for, whatever the fact turned out to be: confirmed, conflicting
    with a success, or naming a foreign route. It must then NOT fall through to
    the generic handler, whose matching is looser and which knows nothing about
    the frozen route — falling back to it would be a way around the stricter
    check, which §46.3 rules out by name.

    Like its delivered/read siblings it runs inside the caller's transaction and
    is deliberately not behind the §42 fence: a failure is a fact about a
    message already sent, not a new effect to fence off.
    """
    from altegio_bot.campaigns.easyweek_voucher_production import delivery_evidence

    outcome = await delivery_evidence.record_callback_failure(
        session,
        status=status,
        whatsapp_event_id=int(event.id) if event is not None else None,
        signature_verified=_event_authenticity_verified(event),
    )
    if outcome.claimed:
        logger.info(
            "status_webhook: voucher production failure recorded match=%s class=%s stored=%s",
            outcome.match_state,
            outcome.failure_class,
            outcome.stored,
        )
    return outcome.claimed


async def _apply_voucher_followup_status(
    session: AsyncSession,
    event: WhatsAppEvent | None,
    status: dict[str, Any],
    kind: str,
) -> bool:
    """Record a delivered/read/failed callback for a §46 FOLLOW-UP message.

    The sixth hook, and the only place a follow-up message's status can ever be
    observed: like every voucher ledger in this family its rows own their
    message ids and deliberately have no ``OutboxMessage``, so a callback naming
    one would otherwise fall through to a lookup that finds nothing.

    Routed on the exact ``provider_message_id``, which is UNIQUE across every
    follow-up run, and then judged against the sender and recipient digests that
    row froze with its claim plus the signature the ingress verified. Anything
    short of all three is kept and marked rather than acted on.

    Returning ``True`` means this callback belonged to the follow-up ledger and
    has been accounted for, whatever the fact turned out to be — confirmed,
    conflicting or unproven. It must then NOT fall through to the generic
    handler, whose matching is looser and which knows nothing about this phase's
    frozen route.

    Deliberately NOT behind the follow-up send fence, for the same reason its
    production siblings are not behind the §42 one: this is a fact about a
    message that has already been sent, not a new effect to fence off. And it
    never touches the ORIGINAL message's status, counters or report — §46.5
    keeps the two records apart.
    """
    from altegio_bot.campaigns.easyweek_voucher_followup import callbacks as followup_callbacks

    outcome = await followup_callbacks.record_followup_callback(
        session,
        status=status,
        kind=kind,
        whatsapp_event_id=int(event.id) if event is not None else None,
        signature_verified=_event_authenticity_verified(event),
    )
    if outcome.claimed:
        logger.info(
            "status_webhook: voucher follow-up %s recorded match=%s advanced=%s contradiction=%s",
            kind,
            outcome.match_state,
            outcome.advanced,
            outcome.contradiction,
        )
    return outcome.claimed


async def _keep_unmatched_voucher_followup_status(
    session: AsyncSession,
    event: WhatsAppEvent | None,
    status: dict[str, Any],
    kind: str,
) -> None:
    """Keep a signed follow-up callback that no row owns yet (§46.3).

    Reached only after every ledger lookup and the ``OutboxMessage`` lookup came
    back empty, which is an ordinary momentary state: Meta can deliver a status
    while the transaction recording the message id is still in flight. The
    binding happens later on the exact identifier, under the lock the status
    hook already holds — never by phone similarity or timestamp proximity.

    An unsigned callback is not kept: authenticity cannot be established after
    the fact, and no later binding may promote one.
    """
    from altegio_bot.campaigns.easyweek_voucher_followup import callbacks as followup_callbacks

    outcome = await followup_callbacks.record_unmatched_followup_callback(
        session,
        status=status,
        kind=kind,
        whatsapp_event_id=int(event.id) if event is not None else None,
        signature_verified=_event_authenticity_verified(event),
    )
    if outcome.stored:
        logger.info("status_webhook: unmatched follow-up %s callback kept for later binding", kind)


async def _keep_unmatched_voucher_failure(
    session: AsyncSession,
    event: WhatsAppEvent | None,
    status: dict[str, Any],
) -> None:
    """Keep a ``failed`` callback that nothing in this database owns yet.

    Reached only after BOTH the production lookup and the ``OutboxMessage``
    lookup came back empty, which is an ordinary momentary state: Meta can
    deliver a status while the transaction that records the message id is still
    in flight. §46.3 requires such an early callback to remain matchable rather
    than be dropped, and the binding happens later on the exact identifier —
    never by phone similarity or timestamp proximity.
    """
    from altegio_bot.campaigns.easyweek_voucher_production import delivery_evidence

    outcome = await delivery_evidence.record_unmatched_callback_failure(
        session,
        status=status,
        whatsapp_event_id=int(event.id) if event is not None else None,
        signature_verified=_event_authenticity_verified(event),
    )
    if outcome.stored:
        logger.info("status_webhook: unmatched failed callback kept for later binding")


async def _keep_unmatched_voucher_status(
    session: AsyncSession,
    event: WhatsAppEvent | None,
    status: dict[str, Any],
    kind: str,
) -> None:
    """Keep a signed ``delivered``/``read`` that nothing in this database owns yet.

    Reached only after BOTH the production lookup and the ``OutboxMessage``
    lookup came back empty, which is an ordinary momentary state: Meta can
    deliver a status while the transaction that records the message id is still
    in flight. §46.3 requires such an early callback to remain matchable rather
    than be dropped, and the binding happens later on the exact identifier —
    never by phone similarity or timestamp proximity.

    An unsigned callback is not kept: authenticity cannot be established after
    the fact, and no later binding may promote one.
    """
    from altegio_bot.campaigns.easyweek_voucher_production import delivery_evidence

    outcome = await delivery_evidence.record_unmatched_status_receipt(
        session,
        status=status,
        kind=kind,
        whatsapp_event_id=int(event.id) if event is not None else None,
        signature_verified=_event_authenticity_verified(event),
    )
    if outcome.stored:
        logger.info("status_webhook: unmatched %s callback kept for later binding", kind)


# The salt for the status-webhook diagnostic handle below. Domain-separated so
# the same identifier logged by some future call site cannot be correlated with
# these lines by digest alone.
_MESSAGE_ID_LOG_DOMAIN: Final = "altegio_bot/whatsapp/status_webhook/provider_message_id/v1"


def _message_id_fingerprint(provider_message_id: object) -> str:
    """A short, stable, one-way handle for one provider message id.

    A Meta message id is not an opaque token. Its base64 payload commonly
    encodes the recipient's phone number, so writing one to a log writes a
    customer's number to a log — which is why §42.8 keeps raw Meta IDs out of
    logs, JSON, exceptions and fixtures altogether.

    What the diagnostic line below actually needs is narrower than the value: an
    operator has to be able to tell two callbacks about the SAME message from
    two about different ones, and to match a line against a later report. A
    stable digest does exactly that and carries nothing back. Truncated to
    twelve hex characters for the same reason the §35 markers are — long enough
    that two live identifiers will not collide, short enough to read.

    ``absent`` rather than a digest of the empty string when there is no id at
    all: a callback that arrived without one is a different fact from one whose
    id happens to hash to something, and an operator should see which.
    """
    text = str(provider_message_id or "")
    if not text:
        return "absent"
    digest = hashlib.sha256(f"{_MESSAGE_ID_LOG_DOMAIN}:{text}".encode("utf-8")).hexdigest()
    return f"fp:{digest[:12]}"


async def _handle_delivery_statuses(
    session: AsyncSession,
    event: WhatsAppEvent | None,
    statuses: list[dict[str, Any]],
) -> list[int]:
    from altegio_bot.campaigns.easyweek_voucher_production import delivery_evidence

    # §46.3 — every lock this transaction will need, taken before the first one
    # of them is used. One Meta delivery can carry `delivered` for one message
    # and `failed` for another of the same batch, and handling them one at a
    # time took the batch header for the first and then asked for the second
    # message's identifier lock — behind a concurrent acceptance that held that
    # identifier and was waiting for the very same header. Declaring the scope
    # up front means no identifier lock is ever requested behind a header lock,
    # so the two orders cannot cross.
    await delivery_evidence.lock_callback_scope(session, (status.get("provider_message_id") for status in statuses))

    updated_outbox_ids: list[int] = []
    outbox_id_to_new_status: dict[int, str] = {}

    for status in statuses:
        kind = status["status"]
        provider_message_id = status["provider_message_id"]

        # The §36 voucher delivery canary owns its message ids and deliberately
        # has no OutboxMessage at all, so this is the only place its
        # delivered/read can ever be observed. The lookup is by exact provider
        # message id; every other callback falls straight through to the
        # ordinary path below, untouched.
        if kind in {"delivered", "read"} and await _apply_voucher_delivery_status(session, provider_message_id, kind):
            continue

        # And the §37.2 manual-basis canary, which owns its message ids the same
        # way. Asked second and only when the first said "not mine": the two
        # ledgers are separate tables and one message id belongs to at most one.
        if kind in {"delivered", "read"} and await _apply_manual_voucher_status(session, provider_message_id, kind):
            continue

        # And the §41 snapshot batch, whose slots own their message ids the same
        # way. Asked third, on the same terms: the four ledgers are separate
        # tables and one message id belongs to at most one of them.
        if kind in {"delivered", "read"} and await _apply_voucher_batch_status(session, provider_message_id, kind):
            continue

        # And the §42 production mailing, asked fourth on the same terms. This
        # is the only place a production slot's delivered/read can ever be
        # observed, and it keeps working with the §42 fence shut: a status
        # about a message already sent is not a new effect to fence off.
        if kind in {"delivered", "read"} and await _apply_voucher_production_status(
            session, provider_message_id, kind, event=event, status=status
        ):
            continue

        # And the §42 mailing's PROVEN failures (§46.3), asked fifth. The four
        # hooks above only run for delivered/read, so a `failed` callback about
        # a production slot used to reach the outbox lookup below, match nothing
        # and be dropped. It is claimed here instead, and once claimed it does
        # not fall through: the generic handler matches more loosely and has no
        # notion of this phase's frozen sender/recipient route.
        if kind == "failed" and await _apply_voucher_production_failure(session, event, status):
            continue

        # And the §46 FOLLOW-UP messages, asked sixth and on the same terms.
        # Their rows own their message ids in a table of their own, so one
        # identifier belongs to at most one of the six ledgers. All three kinds
        # go through one hook, because a follow-up's `failed` is a fact about
        # its own message and belongs beside its `delivered` and `read` rather
        # than in the original mailing's failure ledger.
        if kind in {"delivered", "read", "failed"} and await _apply_voucher_followup_status(
            session, event, status, kind
        ):
            continue

        outbox = await _find_outbox_by_provider_message_id(session, provider_message_id)
        if outbox is None:
            # Reached by every callback kind that nothing above claimed, which is
            # the reason this line is redacted rather than routed away from.
            #
            # The four hooks above only run for `delivered` and `read`, so a
            # `sent` or `failed` callback for a voucher slot arrives here by
            # design — and so does a callback whose id no ledger has yet, which
            # is ordinary: Meta can deliver `sent` while the commit that records
            # the id is still in flight. Asking "does anybody own this id?" is
            # therefore not enough to keep the value out of the log, because for
            # an early or unknown callback the honest answer is "not yet" and the
            # line still gets written.
            #
            # So nothing here depends on ownership: the id is never logged raw,
            # whatever kind it is and whoever it turns out to belong to. Only the
            # kind and a one-way handle are recorded.
            logger.info(
                "status_webhook: no OutboxMessage matched provider_message=%s status=%s",
                _message_id_fingerprint(provider_message_id),
                kind,
            )
            if kind == "failed":
                # Nobody owns this identifier yet, which for a failure is the
                # one case that must not be a drop: §46.3 requires an early
                # callback to stay matchable until the commit that records its
                # message id can claim it.
                await _keep_unmatched_voucher_failure(session, event, status)
            elif kind in {"delivered", "read"}:
                # The same contract for a POSITIVE status, and for the same
                # reason. A `read` can overtake the commit that records the
                # message id, and a repeat callback is not guaranteed: dropping
                # it leaves the slot's audience unprovable for ever. The hook
                # above already holds this identifier's lock.
                await _keep_unmatched_voucher_status(session, event, status, kind)
            if kind in {"delivered", "read", "failed"}:
                # And the follow-up ledger's own early callbacks, in its own
                # table. Its gate is its own — a follow-up row claimed for
                # sending with no identifier yet — so a callback is kept here
                # only while this phase really could be about to own that
                # identifier, and the two keepers cannot claim each other's.
                await _keep_unmatched_voucher_followup_status(session, event, status, kind)
            continue

        chain_resolution = None
        if kind == "failed" or kind in _SUCCESSFUL_DELIVERY_STATUSES:
            chain_resolution = await resolve_status_retry_chain(session, outbox)

        if kind == "failed":
            if chain_resolution is None or chain_resolution.chain is None:
                _record_status_retry_chain_refusal(
                    outbox,
                    (chain_resolution.error if chain_resolution is not None else None)
                    or "retry_chain_identity_unproven",
                )
                if outbox.status in _SUCCESSFUL_DELIVERY_STATUSES:
                    _mark_stale_failed_after_success(outbox, status)
                    continue
                _mark_outbox_delivery_failed(outbox, status, "whatsapp_delivery_failed")
                updated_outbox_ids.append(int(outbox.id))
                outbox_id_to_new_status[int(outbox.id)] = "failed"
                continue

            if await _should_ignore_failed_after_success(session, outbox, chain_resolution.chain):
                _mark_stale_failed_after_success(outbox, status)
                continue
            _mark_outbox_delivery_failed(outbox, status, "whatsapp_delivery_failed")
            updated_outbox_ids.append(int(outbox.id))
            outbox_id_to_new_status[int(outbox.id)] = "failed"
            await _handle_failed_delivery_status(
                session,
                event,
                status,
                outbox=outbox,
                chain=chain_resolution.chain,
            )
            continue

        if kind not in {"sent", "delivered", "read"}:
            continue

        if kind in _SUCCESSFUL_DELIVERY_STATUSES and (chain_resolution is None or chain_resolution.chain is None):
            _record_status_retry_chain_refusal(
                outbox,
                (chain_resolution.error if chain_resolution is not None else None) or "retry_chain_identity_unproven",
            )

        current_rank = _WA_STATUS_RANK.get(outbox.status, 0)
        if outbox.status == "failed" and kind in _SUCCESSFUL_DELIVERY_STATUSES:
            current_rank = -1
        new_rank = _WA_STATUS_RANK.get(kind, 0)
        if new_rank <= current_rank:
            continue

        if outbox.status == "failed":
            outbox.error = None
            recovered_meta = _copy_outbox_meta(outbox)
            recovered_meta["delivery_failed"] = False
            recovered_meta["delivery_recovered_to"] = kind
            recovered_meta["delivery_recovered_at"] = utcnow().isoformat()
            outbox.meta = recovered_meta

        outbox.status = kind
        meta = _copy_outbox_meta(outbox)
        meta[f"wa_status_{kind}"] = {"timestamp": status.get("timestamp")}
        outbox.meta = meta
        updated_outbox_ids.append(int(outbox.id))
        outbox_id_to_new_status[int(outbox.id)] = kind

        if kind in _SUCCESSFUL_DELIVERY_STATUSES:
            if chain_resolution is None or chain_resolution.chain is None:
                # DELIBERATE, not an oversight — do not "fix" this back to a
                # fallback on `outbox.id`.
                #
                # Cancelling siblings needs a chain root, and the only pointer
                # available here is unproven. Acting on it would cancel queued
                # jobs of whatever chain that pointer names — possibly another
                # tenant's — which is worse than the alternative.
                #
                # The accepted cost: a retry already queued for THIS message may
                # still fire after the original landed, and the customer sees a
                # duplicate notification for one booking. That is annoying and
                # visible; cancelling a stranger's retries is silent and wrong.
                # The refusal is audited above via
                # `_record_status_retry_chain_refusal`, so an operator can see
                # which message this happened to.
                continue
            original_outbox_id = chain_resolution.chain.original_outbox_id
            canceled, saw_unproven = await _cancel_queued_delivery_retry_jobs_for_chain(
                session,
                original_outbox_id,
                "Canceled: original delivery later succeeded",
            )
            if canceled:
                logger.info(
                    "Canceled queued delivery retries original_outbox_id=%s canceled_count=%s status=%s",
                    original_outbox_id,
                    canceled,
                    kind,
                )
            if saw_unproven:
                # Rows wear this chain's name without proving membership. They
                # are deliberately left alone, so surface the discrepancy: an
                # operator should know the chain is not what it looks like.
                _record_status_retry_chain_refusal(outbox, "chain_has_unproven_prefix_rows")
                logger.warning(
                    "Delivery retry chain has unproven prefix rows original_outbox_id=%s status=%s",
                    original_outbox_id,
                    kind,
                )

    await _advance_followup_statuses(session, outbox_id_to_new_status)
    return await _campaign_run_ids_for_outbox_ids(session, updated_outbox_ids)


async def _apply_status_updates(
    session: AsyncSession,
    status_updates: list[dict[str, Any]],
) -> list[int]:
    if not status_updates:
        return []

    statuses = [
        {
            "provider_message_id": str(update["wamid"]),
            "status": str(update["status"]).strip().lower(),
            "timestamp": update.get("timestamp"),
            "recipient_id": None,
            "phone_number_id": None,
            "error_code": None,
            "error_title": None,
            "error_details": None,
        }
        for update in status_updates
        if update.get("wamid") and update.get("status")
    ]
    return await _handle_delivery_statuses(session, None, statuses)


async def _handle_failed_delivery_status(
    session: AsyncSession,
    event: WhatsAppEvent | None,
    status: dict[str, Any],
    *,
    outbox: OutboxMessage | None,
    chain: StatusRetryChain,
) -> None:
    provider_message_id = str(status["provider_message_id"])
    if outbox is None:
        return
    if not settings.outbox_delivery_retry_enabled:
        return

    job_type = outbox.template_code
    # PR-9: `review_3d` is retry-enabled for EasyWeek only. It is admitted here
    # because the provider is not known yet — `OutboxMessage` has no provider
    # column — and refused below the moment the chain proves it is Altegio's.
    # Adding it to DELIVERY_RETRY_JOB_TYPES instead would have given Altegio's
    # own review a retry and a delivery deadline it never had.
    if job_type not in DELIVERY_RETRY_JOB_TYPES and job_type not in EASYWEEK_REVIEW_JOB_TYPES:
        return
    if not _is_retryable_delivery_failure(status):
        return

    original_outbox_id = chain.original_outbox_id
    attempt_number = (chain.attempt_number or 0) + 1

    # Resolve the chain's authoritative identity FIRST — before the occupied
    # dedupe key is treated as proof of anything.
    #
    # A taken attempt suffix used to short-circuit here, which meant a row like
    # `delivery_retry:<easyweek_outbox_id>:1` carrying `provider='altegio'` and
    # pointing at EasyWeek domain rows was simply left queued, and the outbox
    # worker would go on to send it with an Altegio template from the Altegio
    # number. "The key is taken" is not "the retry already exists".
    anchor_outbox = chain.anchor_outbox
    original_job = chain.original_job
    identity = chain.identity
    if identity is None:
        resolution = await resolve_retry_identity(
            session,
            anchor_outbox=anchor_outbox,
            original_job=original_job,
            job_type=job_type,
        )
        if resolution.identity is None:
            _record_retry_skip(outbox, resolution.error or "identity_unproven", original_outbox_id)
            logger.warning(
                "Delivery retry refused: reason=%s original_outbox_id=%s outbox_id=%s",
                resolution.error,
                original_outbox_id,
                int(outbox.id),
            )
            return
        identity = resolution.identity
    assert original_job is not None  # guaranteed by resolve_retry_identity / chain resolver

    if attempt_number > DELIVERY_RETRY_MAX_ATTEMPTS:
        if event is not None:
            event.error = f"Delivery retry limit reached for outbox_id={original_outbox_id}"
        return

    dedupe_key = f"{DELIVERY_RETRY_DEDUPE_PREFIX}{original_outbox_id}:{attempt_number}"

    # Budget and success are counted over PROVEN members of this chain, never
    # over everything sharing the key prefix. A stranger's row named after this
    # root must not consume an attempt, and must not be able to declare the
    # chain delivered — either would deny a legitimate retry.
    chain_members = await resolve_retry_chain_members(session, original_outbox_id)
    existing_attempts = chain_members.attempt_numbers

    if len(existing_attempts) >= DELIVERY_RETRY_MAX_ATTEMPTS:
        if event is not None:
            event.error = f"Delivery retry limit reached for outbox_id={original_outbox_id}"
        return

    from altegio_bot.workers.outbox_worker import _delivery_retry_chain_has_success

    if await _delivery_retry_chain_has_success(session, original_outbox_id):
        return

    record: Record | None = None
    if anchor_outbox.record_id is not None:
        record = await session.get(Record, anchor_outbox.record_id)

    delay = _delivery_retry_delay_seconds(attempt_number)
    next_run_at = utcnow() + timedelta(seconds=delay)

    from altegio_bot.workers.outbox_worker import _ORIGINAL_RUN_AT_KEY, _retry_deadline_at

    job_like = SimpleNamespace(job_type=job_type, run_at=anchor_outbox.scheduled_at, payload={})
    deadline = _retry_deadline_at(job_like, record, original_outbox=anchor_outbox)
    if deadline is not None and next_run_at > deadline:
        return

    payload: dict[str, Any] = {
        "kind": "delivery_failed_retry",
        "delivery_retry_of_outbox_id": original_outbox_id,
        "delivery_retry_of_provider_message_id": provider_message_id,
        "delivery_retry_attempt": attempt_number,
        "delivery_retry_error_code": status.get("error_code"),
        "delivery_retry_error_title": status.get("error_title"),
        "delivery_retry_error_details": _sanitize_delivery_detail(status.get("error_details")),
        "delivery_retry_original_outbox_id": original_outbox_id,
    }
    anchor_scheduled = anchor_outbox.scheduled_at
    if anchor_scheduled is not None:
        if anchor_scheduled.tzinfo is None:
            anchor_scheduled = anchor_scheduled.replace(tzinfo=timezone.utc)
        payload[_ORIGINAL_RUN_AT_KEY] = anchor_scheduled.isoformat()
        payload["delivery_retry_original_scheduled_at"] = anchor_scheduled.isoformat()

    if job_type in EASYWEEK_REVIEW_JOB_TYPES:
        if identity.provider != PROVIDER_EASYWEEK:
            # Altegio's review keeps exactly the behaviour it had: no retry.
            _record_retry_skip(outbox, "review_retry_not_enabled_for_provider", original_outbox_id)
            return
        review_identity = easyweek_review_retry_identity(original_job)
        if review_identity is None:
            _record_retry_skip(outbox, "easyweek_review_retry_identity_unproven", original_outbox_id)
            logger.warning(
                "Delivery retry refused: reason=easyweek_review_retry_identity_unproven"
                " original_outbox_id=%s outbox_id=%s",
                original_outbox_id,
                int(outbox.id),
            )
            return
        # Inherited from the ROOT job, never re-derived from today's Record and
        # never taken from the Outbox body or the callback. The send-time guard
        # re-proves all three, and inheriting the originals is what lets it
        # notice a booking that moved between the send and this callback.
        payload["provider"] = PROVIDER_EASYWEEK
        payload["company_id"] = identity.company_id
        payload["booking_uuid"] = review_identity.booking_uuid
        payload["record_starts_at"] = review_identity.record_starts_at
        payload["review_url"] = review_identity.review_url
        payload["job_type"] = job_type

    if job_type in EASYWEEK_REMINDER_JOB_TYPES and identity.provider == PROVIDER_EASYWEEK:
        # Inherited from the ROOT job, never re-derived from today's Record.
        #
        # The EasyWeek reminder guard runs again on this retry and compares the
        # planned start against both the Record and the live API. Reading the
        # current `Record.starts_at` here would quietly agree with a reschedule
        # that happened between the first send and this callback — and deliver a
        # reminder for an appointment the customer no longer has. Carrying the
        # original instant across is what lets the guard catch that.
        reminder_identity = easyweek_reminder_retry_identity(original_job)
        if reminder_identity is None:
            _record_retry_skip(outbox, "easyweek_reminder_retry_identity_unproven", original_outbox_id)
            logger.warning(
                "Delivery retry refused: reason=easyweek_reminder_retry_identity_unproven"
                " original_outbox_id=%s outbox_id=%s",
                original_outbox_id,
                int(outbox.id),
            )
            return
        payload["provider"] = PROVIDER_EASYWEEK
        payload["booking_uuid"] = reminder_identity.booking_uuid
        payload["record_starts_at"] = reminder_identity.record_starts_at
        payload["job_type"] = job_type

    max_attempts = int(getattr(original_job, "max_attempts", 5) or 5)

    outcome = await _create_delivery_retry_job_idempotent(
        session,
        dedupe_key=dedupe_key,
        # provider / company / record / client / job_type all come from the
        # proven identity. Leaving provider to the column default would silently
        # stamp every EasyWeek retry as Altegio, and the retry would then load an
        # Altegio template and send from the Altegio number — the exact
        # cross-tenant leak PR-5 exists to prevent.
        identity=identity,
        original_outbox_id=original_outbox_id,
        attempt_number=attempt_number,
        status="queued",
        run_at=next_run_at,
        attempts=0,
        max_attempts=max_attempts,
        payload=payload,
    )
    if outcome.job is None:
        _record_retry_skip(outbox, f"conflicting_retry_{outcome.reason}", original_outbox_id)
        logger.warning(
            "Delivery retry refused: dedupe_key=%s reason=%s",
            dedupe_key,
            outcome.reason,
        )
        return

    if outcome.action == "reclaimed":
        _record_retry_slot_reclaimed(outbox, outcome.reason or "unknown", original_outbox_id)
        logger.warning(
            "Delivery retry slot reclaimed: dedupe_key=%s reason=%s",
            dedupe_key,
            outcome.reason,
        )

    logger.warning(
        "Scheduled delivery retry original_outbox_id=%s attempt=%s delay_seconds=%s dedupe_key=%s action=%s",
        original_outbox_id,
        attempt_number,
        delay,
        dedupe_key,
        outcome.action,
    )


@dataclass(frozen=True)
class ReplyContextTarget:
    """Resolved reply target for an inbound WhatsApp reply.

    ``chatwoot_message_id`` / ``chatwoot_conversation_id`` point at the prior
    message the client replied to; ``body`` is its display text, used for the
    visible fallback quote when no native id is usable.  ``kind`` records which
    prior message matched:

    - ``"operator"`` — a relayed human-operator message; may carry a native
      ``chatwoot_message_id`` (native ``in_reply_to`` candidate).
    - ``"bot_outbox_message"`` — an automation/campaign send.  In practice these
      rows have no ``chatwoot_message_id`` (it is only populated for operator
      relays), so they render as a visible fallback quote of ``body``.
    """

    chatwoot_message_id: int | None
    chatwoot_conversation_id: int | None
    body: str | None
    kind: str = "operator"
    outbox_id: int | None = None
    template_code: str | None = None
    record_id: int | None = None
    tenant_provider: str | None = None
    company_id: int | None = None
    tenant_error: str | None = None
    chatwoot_route: ChatwootRoute = ChatwootRoute.TENANT
    exact_conversation: bool = False


@dataclass(frozen=True)
class WhatsAppReplyContextTarget:
    provider_message_id: str
    source: str


async def _get_outbox_context_target(
    session: AsyncSession,
    provider_message_id: str | None,
    *,
    phone_e164: str | None,
    operator: bool,
    match_phone_variants: bool = False,
) -> ReplyContextTarget | None:
    """Resolve one phone-scoped Outbox target plus its authoritative route.

    Bot/lifecycle identity comes only from its linked MessageJob. Operator
    identity comes only from its linked WhatsAppSender. The narrow jobless-bot
    exception proves General through the centralized marker plus exact producer
    provenance (or that same provenance for historical markerless rows); the
    equally narrow single-inbox operator exception proves General through the
    marker plus its transport-sender provenance, and then refuses to read that
    sender as tenant evidence.
    Duplicate rows are accepted only when every row proves one route and, for
    tenant routing, one identity; collisions are never resolved by row order.
    """
    if not provider_message_id or not phone_e164:
        return None

    phones = _phone_variants(phone_e164) if match_phone_variants else [phone_e164]
    source_predicate = (
        OutboxMessage.message_source == "operator" if operator else OutboxMessage.message_source != "operator"
    )
    stmt = (
        select(OutboxMessage, MessageJob, WhatsAppSender)
        .outerjoin(MessageJob, MessageJob.id == OutboxMessage.job_id)
        .outerjoin(WhatsAppSender, WhatsAppSender.id == OutboxMessage.sender_id)
        .where(OutboxMessage.provider_message_id == provider_message_id)
        .where(OutboxMessage.phone_e164.in_(phones))
        .where(source_predicate)
        .order_by(OutboxMessage.created_at.desc(), OutboxMessage.id.desc())
    )
    rows = list((await session.execute(stmt)).all())
    if not rows:
        return None

    identities: set[ChatwootTenantIdentity] = set()
    routes: set[ChatwootRoute] = set()
    identity_errors: set[str] = set()
    for outbox, job, sender in rows:
        if operator:
            operator_route, operator_route_error = resolve_operator_outbox_route(
                message_source=outbox.message_source,
                job_id=outbox.job_id,
                template_code=outbox.template_code,
                sender_id=outbox.sender_id,
                meta=outbox.meta,
            )
            if operator_route_error is not None:
                identity_errors.add(operator_route_error)
                continue
            if operator_route is ChatwootRoute.GENERAL:
                # PR-7.4: the single-inbox relay chose a TRANSPORT sender, not a
                # tenant. Reading its branch here is the wrong-inbox bug this
                # provenance exists to prevent, so no identity is recorded at
                # all — the reply and the reaction both go back to General.
                routes.add(ChatwootRoute.GENERAL)
                continue
            if sender is None:
                identity_errors.add("operator_sender_identity_missing")
                continue
            if outbox.company_id != sender.company_id:
                identity_errors.add("operator_sender_company_mismatch")
                continue
            identity = chatwoot_tenant_identity(sender.provider, sender.company_id)
            routes.add(ChatwootRoute.TENANT)
        else:
            if job is None:
                route, route_error = resolve_jobless_bot_outbox_route(
                    message_source=outbox.message_source,
                    job_id=outbox.job_id,
                    provider_message_id=outbox.provider_message_id,
                    template_code=outbox.template_code,
                    meta=outbox.meta,
                )
                if route_error is not None:
                    identity_errors.add(route_error)
                    continue
                assert route is not None
                routes.add(route)
                continue
            if outbox_has_chatwoot_route_marker(outbox.meta):
                identity_errors.add("bot_job_route_marker_conflict")
                continue
            if outbox.company_id != job.company_id:
                identity_errors.add("bot_job_company_mismatch")
                continue
            identity = chatwoot_tenant_identity(job.provider, job.company_id)
            routes.add(ChatwootRoute.TENANT)

        if identity is None:
            identity_errors.add("invalid_outbox_tenant_identity")
            continue
        identities.add(identity)

    if len(identities) > 1:
        identity_errors.add("ambiguous_outbox_tenant_identity")
    if len(routes) > 1:
        identity_errors.add("ambiguous_outbox_chatwoot_route")

    first = rows[0][0]
    identity = next(iter(identities)) if len(identities) == 1 and not identity_errors else None
    route = next(iter(routes)) if len(routes) == 1 and not identity_errors else ChatwootRoute.TENANT
    return ReplyContextTarget(
        chatwoot_message_id=first.chatwoot_message_id,
        chatwoot_conversation_id=first.chatwoot_conversation_id,
        body=first.body,
        kind="operator" if operator else "bot_outbox_message",
        outbox_id=first.id,
        template_code=first.template_code,
        record_id=first.record_id,
        tenant_provider=identity.provider if identity is not None else None,
        company_id=identity.company_id if identity is not None else None,
        tenant_error=sorted(identity_errors)[0] if identity_errors else None,
        chatwoot_route=route,
    )


def _configured_installation_id() -> str | None:
    """This deployment's Chatwoot installation namespace, without a client.

    The reply-context lookups run inside the event transaction and must not
    build an HTTP client just to read a namespace, so the same value
    ``ChatwootClient.installation_id`` exposes is composed from settings here.
    """
    return build_chatwoot_installation_id(settings.chatwoot_base_url, settings.chatwoot_account_id)


def _payload_names_message_from(payload: dict[str, Any], wamid: str, phone_e164: str) -> bool:
    """Whether *payload* carries THIS wamid, sent by THIS phone.

    Stricter than :func:`_payload_message_from_matches_phone`, and the
    difference is the point: one webhook can carry messages from one sender and
    several wamids, so "somebody in this delivery was that phone" does not
    prove that THIS message was. A reply-context lookup that accepted the weaker
    answer could quote a different message of the same delivery.
    """
    target = _normalize_reply_context_id(wamid)
    if not target or not phone_e164:
        return False
    entries = payload.get("entry")
    if not isinstance(entries, list):
        return False
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        changes = entry.get("changes")
        if not isinstance(changes, list):
            continue
        for change in changes:
            if not isinstance(change, dict):
                continue
            value = mapping_or_empty(change.get("value"))
            messages = value.get("messages")
            if not isinstance(messages, list):
                continue
            for message in messages:
                if not isinstance(message, dict):
                    continue
                if _normalize_reply_context_id(message.get("id")) != target:
                    continue
                if _norm_phone(message.get("from")) == phone_e164:
                    return True
    return False


async def _proven_media_deliveries_of_wamid(
    session: AsyncSession,
    provider_message_id: str,
    *,
    phone_e164: str,
) -> list[SettledMediaDelivery]:
    """Settled inbound media deliveries of one wamid, proven to be this sender's.

    The registry is the only record of a file that arrived behind another
    message in the same webhook: the event row can represent one message, so a
    second clip's Chatwoot ids live on its claim and nowhere else. Without this
    lookup a reply to that clip resolved nothing at all.

    Every row is proven on three things before it is returned, which is what
    keeps this from becoming a way to quote somebody else's conversation:

    * the INSTALLATION — a Chatwoot conversation id only means anything inside
      the installation and account the claim was written for;
    * the SENDER — the claim names the event it came from, and that event's
      payload has to carry this exact wamid from this exact phone. An attempt
      whose event is gone is dropped rather than trusted;
    * the CONVERSATION and message id, which the claim only holds once the
      delivery was PROVEN.
    """
    installation_id = _configured_installation_id()
    if installation_id is None:
        return []

    settled = await settled_deliveries_for_wamid(
        session,
        installation_id=installation_id,
        provider_message_id=provider_message_id,
    )
    proven: list[SettledMediaDelivery] = []
    for delivery in settled:
        if delivery.whatsapp_event_id is None:
            continue
        source = (
            await session.execute(select(WhatsAppEvent).where(WhatsAppEvent.id == delivery.whatsapp_event_id))
        ).scalar_one_or_none()
        if source is None:
            continue
        source_payload = source.payload or {}
        if not isinstance(source_payload, dict):
            continue
        if not _payload_names_message_from(source_payload, delivery.provider_message_id, phone_e164):
            continue
        proven.append(delivery)
    return proven


async def _proven_media_deliveries_of_chatwoot_message(
    session: AsyncSession,
    chatwoot_message_id: int | None,
    *,
    chatwoot_conversation_id: int | None,
    phone_e164: str | None,
) -> list[SettledMediaDelivery]:
    """Settled inbound media deliveries that became ONE Chatwoot message.

    The mirror image of :func:`_proven_media_deliveries_of_wamid`, proven on the
    same three things, for the operator's direction: Chatwoot says which message
    was replied to, and this says which customer file it was — and therefore
    which wamid the answer must carry as its Meta context.
    """
    installation_id = _configured_installation_id()
    if installation_id is None or not phone_e164:
        return []

    settled = await settled_deliveries_for_chatwoot_message(
        session,
        installation_id=installation_id,
        chatwoot_message_id=chatwoot_message_id,
        conversation_id=chatwoot_conversation_id,
    )
    proven: list[SettledMediaDelivery] = []
    for delivery in settled:
        if delivery.whatsapp_event_id is None:
            continue
        source = (
            await session.execute(select(WhatsAppEvent).where(WhatsAppEvent.id == delivery.whatsapp_event_id))
        ).scalar_one_or_none()
        if source is None:
            continue
        source_payload = source.payload or {}
        if not isinstance(source_payload, dict):
            continue
        if not _payload_names_message_from(source_payload, delivery.provider_message_id, phone_e164):
            continue
        proven.append(delivery)
    return proven


async def _get_prior_inbound_context_target(
    session: AsyncSession,
    provider_message_id: str | None,
    *,
    phone_e164: str | None,
) -> ReplyContextTarget | None:
    """Resolve a prior Meta inbound event to its exact Chatwoot conversation.

    The persisted pair ``chatwoot_message_id`` and
    ``forwarded_chatwoot_conversation_id`` is authoritative only for a
    Meta-origin ``wa:%`` row whose payload proves the same sender phone.  A
    repeated wamid may produce duplicate audit rows; identical persisted pairs
    are safe, while distinct pairs fail closed without choosing by row order.
    Incomplete rows remain an ordinary miss and may use the separately validated
    General fallback.
    """
    if not provider_message_id or not phone_e164:
        return None

    stmt = (
        select(WhatsAppEvent)
        .where(WhatsAppEvent.whatsapp_message_id == provider_message_id)
        .where(WhatsAppEvent.dedupe_key.like("wa:%"))
        .order_by(WhatsAppEvent.received_at.desc(), WhatsAppEvent.id.desc())
        .limit(20)
    )
    exact_pairs: set[tuple[int, int]] = set()
    for candidate in (await session.execute(stmt)).scalars().all():
        candidate_payload = candidate.payload or {}
        if not isinstance(candidate_payload, dict):
            continue
        if not _payload_message_from_matches_phone(candidate_payload, phone_e164):
            continue

        message_id = optional_chatwoot_id(candidate.chatwoot_message_id)
        conversation_id = optional_chatwoot_id(candidate.forwarded_chatwoot_conversation_id)
        if message_id in (None, 0) or conversation_id in (None, 0):
            continue
        exact_pairs.add((message_id, conversation_id))

    # A file that arrived behind another message in the same webhook has its
    # proven pair on its delivery claim and on no event row, so the registry is
    # consulted as well. Its pairs join the SAME ambiguity test rather than
    # being preferred or used as a fallback: two different answers about one
    # wamid must fail closed however they were found.
    for delivery in await _proven_media_deliveries_of_wamid(
        session,
        provider_message_id,
        phone_e164=phone_e164,
    ):
        exact_pairs.add((delivery.chatwoot_message_id, delivery.conversation_id))

    if not exact_pairs:
        return None
    if len(exact_pairs) > 1:
        return ReplyContextTarget(
            chatwoot_message_id=None,
            chatwoot_conversation_id=None,
            body=None,
            kind="prior_inbound_whatsapp_event",
            tenant_error="ambiguous_prior_inbound_conversation",
            exact_conversation=True,
        )

    message_id, conversation_id = next(iter(exact_pairs))
    return ReplyContextTarget(
        chatwoot_message_id=message_id,
        chatwoot_conversation_id=conversation_id,
        body=None,
        kind="prior_inbound_whatsapp_event",
        exact_conversation=True,
    )


async def _get_reply_context_target(
    session: AsyncSession,
    provider_message_id: str | None,
    *,
    phone_e164: str | None,
) -> ReplyContextTarget | None:
    """Resolve a replied-to wamid to an authoritative prior message.

    Scoped to ``phone_e164`` as defense-in-depth so a malformed/spoofed
    ``context.id`` can never resolve to another client's message.  Two-step
    lookup, operator first (operator always wins when both match the same wamid):

    1. operator-relay row (``message_source='operator'``) — may carry a native
       ``chatwoot_message_id``; returned with ``kind='operator'``.
    2. bot/automation row (``message_source != 'operator'``) — typically has no
       native id, so it drives the visible fallback quote from ``body``;
       returned with ``kind='bot_outbox_message'``.
    3. prior Meta-origin inbound WhatsAppEvent with the same payload phone and a
       complete persisted Chatwoot message/conversation pair; returned as an
       exact conversation target.

    Returns ``None`` on a miss.
    """
    operator_target = await _get_outbox_context_target(
        session,
        provider_message_id,
        phone_e164=phone_e164,
        operator=True,
    )
    if operator_target is not None:
        return operator_target

    bot_target = await _get_outbox_context_target(
        session,
        provider_message_id,
        phone_e164=phone_e164,
        operator=False,
    )
    if bot_target is not None:
        return bot_target

    return await _get_prior_inbound_context_target(
        session,
        provider_message_id,
        phone_e164=phone_e164,
    )


async def _get_whatsapp_reply_context_target(
    session: AsyncSession,
    chatwoot_message_id: int | None,
    *,
    chatwoot_conversation_id: int | None,
    phone_e164: str | None,
) -> WhatsAppReplyContextTarget | None:
    """Resolve a Chatwoot Reply target to a WhatsApp wamid for Meta context.

    Source A is a real inbound WhatsAppEvent that PR1 forwarded into the same
    Chatwoot conversation.  Source B is a previous human operator OutboxMessage
    in the same conversation.  Both are phone-scoped defense-in-depth checks.
    """
    if not chatwoot_message_id or not chatwoot_conversation_id or not phone_e164:
        return None

    event_stmt = (
        select(WhatsAppEvent)
        .where(WhatsAppEvent.chatwoot_message_id == chatwoot_message_id)
        .where(WhatsAppEvent.forwarded_chatwoot_conversation_id == chatwoot_conversation_id)
        .where(WhatsAppEvent.whatsapp_message_id.is_not(None))
        .where(WhatsAppEvent.whatsapp_message_id != "")
        .where(WhatsAppEvent.dedupe_key.like("wa:%"))
        .order_by(WhatsAppEvent.received_at.desc(), WhatsAppEvent.id.desc())
        .limit(20)
    )
    event_res = await session.execute(event_stmt)
    for candidate in event_res.scalars().all():
        candidate_payload = candidate.payload or {}
        if not isinstance(candidate_payload, dict):
            continue
        if _payload_message_from_matches_phone(candidate_payload, phone_e164):
            provider_message_id = _normalize_reply_context_id(candidate.whatsapp_message_id)
            if provider_message_id:
                return WhatsAppReplyContextTarget(
                    provider_message_id=provider_message_id,
                    source="whatsapp_event",
                )

    # Source C: an inbound media delivery that became this Chatwoot message.
    # Checked before the operator Outbox because it answers about an INBOUND
    # message — the customer's own file — which is what an operator replying to
    # a clip is pointing at. Scoped to the installation, the conversation and
    # the sender, and ambiguity refuses rather than picks: two wamids claiming
    # one Chatwoot message would make the Meta context a guess.
    media_wamids = {
        delivery.provider_message_id
        for delivery in await _proven_media_deliveries_of_chatwoot_message(
            session,
            chatwoot_message_id,
            chatwoot_conversation_id=chatwoot_conversation_id,
            phone_e164=phone_e164,
        )
    }
    if len(media_wamids) == 1:
        provider_message_id = _normalize_reply_context_id(next(iter(media_wamids)))
        if provider_message_id:
            return WhatsAppReplyContextTarget(
                provider_message_id=provider_message_id,
                source="inbound_media_delivery",
            )
    if len(media_wamids) > 1:
        logger.warning(
            "chatwoot: several inbound media deliveries claim one Chatwoot message conversation_id=%s",
            safe_log_value(chatwoot_conversation_id, limit=32),
        )
        return None

    outbox_stmt = (
        select(OutboxMessage.provider_message_id)
        .where(OutboxMessage.chatwoot_message_id == chatwoot_message_id)
        .where(OutboxMessage.chatwoot_conversation_id == chatwoot_conversation_id)
        .where(OutboxMessage.phone_e164 == phone_e164)
        .where(OutboxMessage.message_source == "operator")
        .where(OutboxMessage.provider_message_id.is_not(None))
        .where(OutboxMessage.provider_message_id != "")
        .order_by(OutboxMessage.created_at.desc(), OutboxMessage.id.desc())
        .limit(1)
    )
    outbox_res = await session.execute(outbox_stmt)
    provider_message_id = _normalize_reply_context_id(outbox_res.scalar_one_or_none())
    if provider_message_id:
        return WhatsAppReplyContextTarget(
            provider_message_id=provider_message_id,
            source="outbox_operator",
        )

    return None


# Visible fallback quotes show a short, single-line preview of the replied-to
# message (like native messengers), so a long bot/automation body does not flood
# the Chatwoot bubble.
_REPLY_CONTEXT_QUOTE_PREVIEW_MAX_CHARS = 100


def _shorten_reply_context_quote(body: str, max_chars: int = _REPLY_CONTEXT_QUOTE_PREVIEW_MAX_CHARS) -> str:
    """Collapse whitespace and truncate a quoted body to a short preview.

    Trims, collapses any internal whitespace/newlines to single spaces, and
    truncates to ``max_chars`` with a trailing ``…`` only when truncation happens.
    """
    preview = re.sub(r"\s+", " ", body.strip())
    if len(preview) <= max_chars:
        return preview
    return preview[:max_chars].rstrip() + "…"


def _format_reply_context_prefix(quoted_body: str | None) -> str:
    """Build the visible quote prefix shown above a WhatsApp reply in Chatwoot.

    Used for every inbound WhatsApp reply that carries context, regardless of
    whether native ``content_attributes`` are also sent through the Chatwoot API,
    so the operator always sees the replied-to message in the body. When
    ``quoted_body`` is missing it returns a generic reply marker; otherwise the
    body is rendered as a short single-line preview. This helper only formats
    visible body text; it does not decide native-vs-API metadata.
    """
    if not quoted_body:
        return "↩️ Ответ на сообщение в WhatsApp"
    if quoted_body == "[image]":
        return "↩️ Ответ на изображение"
    return f"↩️ Ответ на сообщение:\n«{_shorten_reply_context_quote(quoted_body)}»"


def _inbound_target_inbox(
    *,
    chatwoot_route: ChatwootRoute,
    tenant_provider: object,
    company_id: object,
    tenant_error: str | None,
) -> tuple[int | None, str | None]:
    """Resolve one proven context target through the shared route map.

    This helper is intentionally shared by text replies and reactions so their
    General/tenant and configured/invalid/unconfigured semantics cannot drift.
    """
    parsed = parse_chatwoot_inbox_company_map(settings.chatwoot_inbox_company_map)
    if not parsed.configured:
        return None, None
    if not parsed.valid:
        return None, "invalid_inbox_company_map"
    if not parsed.provider_scoped:
        return None, "provider_scope_missing"
    if tenant_error is not None:
        return None, tenant_error
    if chatwoot_route is ChatwootRoute.GENERAL:
        return resolve_chatwoot_general_inbox(parsed, settings.chatwoot_inbox_id)
    if chatwoot_route is not ChatwootRoute.TENANT:
        return None, "invalid_chatwoot_route"
    return resolve_chatwoot_tenant_inbox(parsed, tenant_provider, company_id)


def _inbound_general_inbox() -> tuple[int | None, str | None]:
    """Resolve a configured, isolated General inbox or legacy single-inbox."""
    parsed = parse_chatwoot_inbox_company_map(settings.chatwoot_inbox_company_map)
    return resolve_chatwoot_general_inbox(parsed, settings.chatwoot_inbox_id)


_TENANT_ROUTE_ERROR_PREFIX: Final = "chatwoot tenant routing failed: "


def _raise_inbound_tenant_route_error(
    event: WhatsAppEvent,
    reason: str,
    *,
    action: str,
    bind_event: bool = True,
    error_prefix: str = _TENANT_ROUTE_ERROR_PREFIX,
) -> None:
    """Persist/log only a stable technical reason, then fail the event closed.

    ``bind_event`` false means this refusal belongs to a file the event row does
    not represent — a second clip in the same delivery. The reason is logged and
    raised, but it is NOT written to ``event.error``: that field holds the
    verdict of the message the row stands for, and overwriting it would erase a
    delivery that succeeded moments earlier.

    ``error_prefix`` is who the refusal BELONGS to. A media delivery passes its
    own kind's prefix, because a routing refusal is the reason that delivery did
    not happen — and the reconciliation may only clear an error its own file's
    proof answers. Written under the generic prefix, the refusal looked like
    somebody else's failure: the operator corrected the inbox map, the clip was
    delivered on the next pass, and the event still reported a map that was no
    longer wrong. The log line keeps the routing marker either way, so what an
    operator greps for does not depend on which message hit it.
    """
    safe_error = f"{error_prefix}{reason}"
    if bind_event:
        event.error = safe_error
    logger.warning(
        "chatwoot: inbound tenant routing blocked event_id=%s action=%s reason=%s",
        event.id,
        action,
        reason,
    )
    raise RuntimeError(safe_error)


@dataclass(frozen=True)
class InboundDestination:
    """Where ONE inbound Meta message belongs in Chatwoot.

    ``exact_conversation_id`` is a proven prior conversation and bypasses inbox
    selection entirely; otherwise ``inbox_id`` names the inbox whose
    conversation is created or reused. ``route`` and ``target`` are carried so
    the caller can still decide the contact name and any native reply metadata
    exactly as the text path always has.

    Lifted out of ``_forward_text_to_chatwoot`` so inbound AUDIO is routed by
    the same code rather than by a second copy of these rules. A second copy is
    how the General / tenant / affinity / exact-conversation / one-inbox
    semantics would eventually disagree between two kinds of message from the
    same customer — and disagreeing means showing a conversation in an inbox
    the operator is not looking at, or in the wrong salon's.
    """

    inbox_id: int | None
    exact_conversation_id: int | None
    route: ChatwootRoute
    target: ReplyContextTarget | None


async def _resolve_inbound_destination(
    session: AsyncSession,
    event: WhatsAppEvent,
    *,
    phone_e164: str,
    reply_to_provider_message_id: str | None,
    action: str,
    bind_event: bool = True,
    error_prefix: str = _TENANT_ROUTE_ERROR_PREFIX,
) -> InboundDestination:
    """Resolve the inbox/conversation an inbound customer message is shown in.

    Behaviour is the text path's own, unchanged. ``action`` only labels the
    routing-refusal reason an operator reads, so a blocked audio and a blocked
    reply are distinguishable in the log without changing either verdict.

    ``error_prefix`` is passed straight to
    :func:`_raise_inbound_tenant_route_error`: a media delivery owns the refusal
    that stopped it, so a later proof of that file is allowed to clear it.
    """
    target: ReplyContextTarget | None = None
    inbox_id: int | None = None
    exact_conversation_id: int | None = None
    destination_route = ChatwootRoute.GENERAL
    if reply_to_provider_message_id:
        # Resolve and prove tenant identity before a Chatwoot client exists or a
        # conversation is selected. Unknown targets intentionally stay General.
        target = await _get_reply_context_target(
            session,
            reply_to_provider_message_id,
            phone_e164=phone_e164,
        )
        if target is not None:
            if target.exact_conversation:
                if target.tenant_error is not None:
                    _raise_inbound_tenant_route_error(
                        event, target.tenant_error, action=action, bind_event=bind_event, error_prefix=error_prefix
                    )
                exact_conversation_id = optional_chatwoot_id(target.chatwoot_conversation_id)
                exact_message_id = optional_chatwoot_id(target.chatwoot_message_id)
                if exact_conversation_id in (None, 0) or exact_message_id in (None, 0):
                    _raise_inbound_tenant_route_error(
                        event,
                        "invalid_prior_inbound_conversation",
                        action=action,
                        bind_event=bind_event,
                        error_prefix=error_prefix,
                    )
            else:
                destination_route = target.chatwoot_route
                inbox_id, routing_error = _inbound_target_inbox(
                    chatwoot_route=target.chatwoot_route,
                    tenant_provider=target.tenant_provider,
                    company_id=target.company_id,
                    tenant_error=target.tenant_error,
                )
                if routing_error is not None:
                    _raise_inbound_tenant_route_error(
                        event, routing_error, action=action, bind_event=bind_event, error_prefix=error_prefix
                    )

    if _inbound_mode_forces_general():
        # One-inbox display rollback: drop any branch destination and any
        # cross-inbox conversation, so nothing is shown in — or threaded into —
        # an inbox the operator is not looking at.
        inbox_id = None
        exact_conversation_id = None
        destination_route = ChatwootRoute.GENERAL
    elif exact_conversation_id is None and inbox_id is None:
        affinity_inbox, affinity_route, affinity_error = await _inbound_affinity_inbox(session, phone_e164)
        if affinity_error is not None:
            _raise_inbound_tenant_route_error(
                event, affinity_error, action=action, bind_event=bind_event, error_prefix=error_prefix
            )
        if affinity_inbox is not None:
            inbox_id = affinity_inbox
            destination_route = affinity_route

    if exact_conversation_id is None and inbox_id is None:
        inbox_id, routing_error = _inbound_general_inbox()
        if routing_error is not None:
            _raise_inbound_tenant_route_error(
                event, routing_error, action=action, bind_event=bind_event, error_prefix=error_prefix
            )

    return InboundDestination(
        inbox_id=inbox_id,
        exact_conversation_id=exact_conversation_id,
        route=destination_route,
        target=target,
    )


async def _resolve_inbound_contact_name(
    session: AsyncSession,
    destination: InboundDestination,
    *,
    phone_e164: str,
) -> str | None:
    """The contact name a NEW tenant-inbox conversation is created with.

    Only for a tenant destination that still has to resolve its conversation:
    an exact prior conversation already exists and is never renamed, and a
    General conversation is deliberately left without a branch's client name.
    """
    if destination.exact_conversation_id is not None or destination.route is not ChatwootRoute.TENANT:
        return None
    stmt = (
        select(Client.display_name)
        .where(Client.phone_e164.in_(_phone_variants(phone_e164)))
        .where(Client.display_name.is_not(None))
        .limit(1)
    )
    target = destination.target
    if target is not None:
        stmt = stmt.where(
            Client.provider == target.tenant_provider,
            Client.company_id == target.company_id,
        )
    return (await session.execute(stmt)).scalar_one_or_none()


async def _forward_text_to_chatwoot(
    session: AsyncSession,
    event: WhatsAppEvent,
    *,
    phone_e164: str,
    text: str,
    reply_to_provider_message_id: str | None = None,
) -> None:
    """Forward an inbound Meta-origin text to Chatwoot with reply context.

    When a WhatsApp reply carries context, the worker tries to resolve the
    replied-to message. For same-conversation targets with a Chatwoot message id,
    native ``in_reply_to`` metadata is sent through the Chatwoot REST API. In the
    default ``fallback_only`` mode the message body stays clean and Chatwoot
    renders the native reply preview.

    Visible body quotes are added only when native metadata is unavailable/unsafe
    (bot or automation target without a native Chatwoot id, cross-conversation
    target, missing target), or when ``CHATWOOT_REPLY_CONTEXT_VISIBLE_QUOTE_MODE``
    is set to ``always``. Visible quotes use a shortened single-line preview.

    ``altegio_bot`` never writes to Chatwoot's database. Records the destination
    in ``forwarded_chatwoot_conversation_id`` — never in
    ``chatwoot_conversation_id``, which stays a Chatwoot-origin source marker.
    """
    destination = await _resolve_inbound_destination(
        session,
        event,
        phone_e164=phone_e164,
        reply_to_provider_message_id=reply_to_provider_message_id,
        action="reply",
    )
    target = destination.target
    inbox_id = destination.inbox_id
    exact_conversation_id = destination.exact_conversation_id
    client_name = await _resolve_inbound_contact_name(session, destination, phone_e164=phone_e164)

    cw = ChatwootClient(inbox_id=inbox_id) if inbox_id is not None else ChatwootClient()
    try:
        if exact_conversation_id is not None:
            conversation_id = exact_conversation_id
        else:
            conversation_id = await cw.get_or_create_incoming_conversation(
                phone_e164,
                contact_name=client_name,
            )

        content = text
        content_attributes: dict[str, Any] | None = None
        if reply_to_provider_message_id:
            native_ok = (
                target is not None
                and target.chatwoot_message_id is not None
                and target.chatwoot_conversation_id == conversation_id
            )
            if native_ok:
                # Best-effort native metadata through the API only; never relied
                # upon for visibility and never written to Chatwoot's database.
                content_attributes = {
                    "in_reply_to": target.chatwoot_message_id,
                    "in_reply_to_external_id": reply_to_provider_message_id,
                }
            elif (
                target is not None
                and target.chatwoot_message_id is not None
                and target.chatwoot_conversation_id != conversation_id
            ):
                logger.info(
                    "reply_context: skipping native mapping, conversation differs "
                    "target_conversation_id=%s destination_conversation_id=%s",
                    target.chatwoot_conversation_id,
                    conversation_id,
                )

            # Add a visible body quote for every reply with context EXCEPT a native
            # same-conversation reply in the default fallback_only mode: there
            # Chatwoot renders its own native reply preview, so a body quote would
            # duplicate it. Mode "always" keeps the quote unconditionally. Uses the
            # target body when known, otherwise a generic reply marker.
            add_visible_quote = not native_ok or settings.chatwoot_reply_context_visible_quote_mode == "always"
            if add_visible_quote:
                quoted_body = target.body if target is not None else None
                content = f"{_format_reply_context_prefix(quoted_body)}\n\n{text}"

            # Low-noise observability for reply-context resolution. Safe technical
            # fields only — never body/content/tokens/URLs/payload.
            if target is not None:
                logger.debug(
                    "reply_context: resolved target_found=True target_kind=%s has_native_id=%s "
                    "conversation_matches=%s native_reply=%s visible_quote=%s "
                    "destination_conversation_id=%s target_conversation_id=%s",
                    target.kind,
                    target.chatwoot_message_id is not None,
                    target.chatwoot_conversation_id == conversation_id,
                    native_ok,
                    add_visible_quote,
                    conversation_id,
                    target.chatwoot_conversation_id,
                )
            else:
                logger.debug(
                    "reply_context: target not found native_reply=False visible_quote=%s "
                    "destination_conversation_id=%s",
                    add_visible_quote,
                    conversation_id,
                )

        message_id = await cw.send_message(
            conversation_id,
            content,
            message_type="incoming",
            content_attributes=content_attributes,
        )
    except Exception as exc:
        # Keep the persisted error free of URLs/tokens/response bodies.
        safe_error = f"chatwoot forward failed: {type(exc).__name__}"
        event.error = safe_error
        logger.warning(
            "chatwoot: forward failed event_id=%s %s",
            event.id,
            type(exc).__name__,
        )
        raise RuntimeError(safe_error) from None
    finally:
        await cw.aclose()

    event.forwarded_chatwoot_conversation_id = conversation_id
    event.chatwoot_message_id = message_id
    event.error = None
    # No phone / client name / message body: see docs/easyweek/capture_runbook.md
    # §4.1 — tracing goes through these technical ids, details come from the DB.
    logger.info(
        "Forwarded incoming message to Chatwoot event_id=%s conversation_id=%s message_id=%s native_reply=%s",
        event.id,
        safe_log_value(conversation_id, limit=32),
        safe_log_value(message_id, limit=32),
        content_attributes is not None,
    )


@dataclass(frozen=True)
class _InboundMediaSpec:
    """Everything that differs between delivering an audio and delivering a video.

    The delivery itself — the durable claim, the order of the steps, the
    reconciliation of an unknown outcome, the recovery pass — is one piece of
    code, because every defect it was written against is about evidence and
    timing rather than about what is inside the file. A second copy would be two
    implementations of exactly-once that agree only until one of them is
    changed.

    What genuinely differs is gathered here:

    * ``kind`` is the value recorded on the claim, and also the label an
      operator reads in a routing refusal, so a blocked clip and a blocked
      recording are distinguishable without changing either verdict;
    * ``retrieve`` is the Meta read, whose MIME acceptance set is per type on
      purpose — see ``whatsapp_media``;
    * ``find_message`` is the reconciliation, which must look for the matching
      attachment TYPE: a video attempt that accepted an audio message as proof
      would settle its claim and leave the clip undelivered;
    * ``error_prefix`` is the only error a late confirmation of this kind may
      clear, so a video confirmation cannot launder an audio failure;
    * ``records_a_final_attachment_refusal`` is whether a refusal of the FILE
      itself is written onto the claim for this kind. Only video does. A
      recording has always been treated the other way round — the claim is
      released and a later envelope of the same wamid delivers the file once the
      receiving side will take it — and that is a SHIPPED behaviour, not an
      oversight to tidy up on the way past: it is what makes an operator raising
      Chatwoot's attachment limit enough for the voice note already in the
      queue. Changing it belongs to a change about audio, with its own
      reasoning, not to this one;
    * ``log_label``, ``blocked_marker`` and ``log_details`` keep each kind's log
      lines greppable and carry nothing but technical facts.

    ``blocked_marker`` is spelled out per kind rather than composed from
    ``log_label`` because the audio one is an OPERATIONAL CONTRACT, not a
    cosmetic string: the deployment's log filter is
    ``inbound_audio:|inbound audio blocked|inbound_audio_recovery:``, and audio
    refusals have always been written with spaces — "inbound audio blocked".
    Composing the marker from ``log_label`` silently produced
    "inbound_audio blocked", which that filter does not match, so every audio
    refusal became invisible to the people watching for it. The video marker is
    its own string for the same reason: a separate word an operator can grep for
    on its own.
    """

    kind: str
    error_prefix: str
    log_label: str
    blocked_marker: str
    retrieve: Callable[..., Awaitable[Any]]
    find_message: Callable[[ChatwootClient, int, str], Awaitable[Any]]
    log_details: Callable[[Any, str], str]
    records_a_final_attachment_refusal: bool

    @property
    def recovery_log_label(self) -> str:
        """The recovery pass's prefix: ``inbound_audio_recovery`` for audio."""
        return f"{self.log_label}_recovery"


async def _retrieve_inbound_audio(
    *,
    media_id: str,
    phone_number_id: str,
    declared_mime_type: object,
    voice: bool,
) -> Any:
    return await download_inbound_audio(
        media_id=media_id,
        phone_number_id=phone_number_id,
        declared_mime_type=declared_mime_type,
        voice=voice,
    )


async def _retrieve_inbound_video(
    *,
    media_id: str,
    phone_number_id: str,
    declared_mime_type: object,
    voice: bool,
) -> Any:
    # `voice` is a property of a recording and Meta never sets it on a video,
    # so it is accepted for one uniform call shape and deliberately dropped.
    del voice
    return await download_inbound_video(
        media_id=media_id,
        phone_number_id=phone_number_id,
        declared_mime_type=declared_mime_type,
    )


_AUDIO_MEDIA_SPEC: Final[_InboundMediaSpec] = _InboundMediaSpec(
    kind=MEDIA_KIND_AUDIO,
    error_prefix="inbound audio failed: ",
    log_label="inbound_audio",
    # Unchanged since the audio path shipped, and watched by a deployed filter.
    blocked_marker="inbound audio blocked",
    retrieve=_retrieve_inbound_audio,
    find_message=lambda cw, conversation_id, wamid: cw.find_incoming_audio_message(conversation_id, wamid),
    # `voice` marks a recorded note; an audio file picked from the gallery omits
    # it. Read directly, because this spec's `retrieve` always answers with an
    # `InboundAudio` and a defensive default would hide the day it does not.
    log_details=lambda media, caption: f" voice={media.voice}",
    records_a_final_attachment_refusal=False,
)

_VIDEO_MEDIA_SPEC: Final[_InboundMediaSpec] = _InboundMediaSpec(
    kind=MEDIA_KIND_VIDEO,
    error_prefix="inbound video failed: ",
    log_label="inbound_video",
    blocked_marker="inbound video blocked",
    retrieve=_retrieve_inbound_video,
    find_message=lambda cw, conversation_id, wamid: cw.find_incoming_video_message(conversation_id, wamid),
    # Whether a caption travelled with the clip, never the caption itself: the
    # text is the customer's words and does not belong in the log.
    log_details=lambda media, caption: f" captioned={bool(caption)}",
    # A clip is the size this exists for: refused for what it IS, it would
    # otherwise be downloaded and uploaded in full on every pass for the same
    # answer.
    records_a_final_attachment_refusal=True,
)

# How a recorded attempt is mapped back to the code that can finish it. Keyed by
# the value stored on the claim, so a recovery pass months later reconciles an
# attempt as the type it actually uploaded rather than as whatever type the
# worker happens to be handling now.
_MEDIA_SPEC_BY_KIND: Final[dict[str, _InboundMediaSpec]] = {
    _AUDIO_MEDIA_SPEC.kind: _AUDIO_MEDIA_SPEC,
    _VIDEO_MEDIA_SPEC.kind: _VIDEO_MEDIA_SPEC,
}


def _raise_inbound_media_error(
    event: WhatsAppEvent,
    reason: str,
    *,
    spec: _InboundMediaSpec,
    conversation_id: int | None = None,
    bind_event: bool = True,
) -> None:
    """Persist a stable technical reason, then fail the event closed.

    The reason is the diagnosable state. It names WHY the file did not land
    and, when one was already chosen, WHICH Chatwoot conversation to look in —
    and nothing else: no access token, no Meta download URL, no phone number,
    no webhook body, no caption, no byte of media, no Chatwoot response body.

    Failing closed is the point. ``process_one_event`` commits this event as
    ``failed``, and a failed event is not picked up again by ``lock_next_batch``
    or by the stale-``processing`` recovery, so an indeterminate attachment POST
    can never be repeated blindly by the worker loop. Re-examining it is an
    explicit operator action, and by then the reconciliation below will answer
    the duplicate question for itself.
    """
    detail = reason if conversation_id is None else f"{reason} conversation_id={conversation_id}"
    safe_error = f"{spec.error_prefix}{detail}"
    if bind_event:
        # Only the message the event row REPRESENTS may write its verdict there.
        # A second clip in the same delivery that stamped its own failure here
        # would overwrite the first message's outcome — which is the one
        # `process_one_event` commits and an operator reads.
        event.error = safe_error
    logger.warning(
        "chatwoot: %s event_id=%s reason=%s conversation_id=%s",
        spec.blocked_marker,
        event.id,
        reason,
        safe_log_value(conversation_id, limit=32),
    )
    raise RuntimeError(safe_error) from None


def _raise_inbound_audio_error(
    event: WhatsAppEvent,
    reason: str,
    *,
    conversation_id: int | None = None,
) -> None:
    """:func:`_raise_inbound_media_error` for the audio path."""
    _raise_inbound_media_error(
        event,
        reason,
        spec=_AUDIO_MEDIA_SPEC,
        conversation_id=conversation_id,
    )


async def _prior_forwarded_inbound_ids(
    session: AsyncSession,
    event: WhatsAppEvent,
    *,
    wamid: str,
    phone_e164: str,
    spec: _InboundMediaSpec,
    bind_event: bool = True,
) -> tuple[int, int] | None:
    """The Chatwoot message/conversation a PREVIOUS envelope of this wamid became.

    The event row cannot be the deduplication boundary for a media file. Meta
    may redeliver the same message inside a different webhook envelope, and the
    ingress stores that as a NEW event with a ``dedupe_key`` of its own — so the
    only thing that identifies the message across envelopes is its wamid.

    Scoped to the sender's phone as defense-in-depth, exactly like the reply
    context lookup, so a malformed or spoofed id cannot resolve to another
    client's conversation. Only a COMPLETE pair is evidence; an incomplete row
    is an earlier attempt that did not land and proves nothing. Two distinct
    complete pairs are refused rather than chosen between.

    One wamid is one Meta message, so the pair this finds belongs to the same
    file whatever its type — which is why the query is not narrowed by kind and
    why ``spec`` only decides how a refusal is spelled.
    """
    stmt = (
        select(WhatsAppEvent)
        .where(WhatsAppEvent.whatsapp_message_id == wamid)
        .where(WhatsAppEvent.dedupe_key.like("wa:%"))
        .order_by(WhatsAppEvent.received_at.desc(), WhatsAppEvent.id.desc())
        .limit(20)
    )
    if event.id is not None:
        stmt = stmt.where(WhatsAppEvent.id != event.id)

    pairs: set[tuple[int, int]] = set()
    for candidate in (await session.execute(stmt)).scalars().all():
        candidate_payload = candidate.payload or {}
        if not isinstance(candidate_payload, dict):
            continue
        if not _payload_message_from_matches_phone(candidate_payload, phone_e164):
            continue
        message_id = optional_chatwoot_id(candidate.chatwoot_message_id)
        conversation_id = optional_chatwoot_id(candidate.forwarded_chatwoot_conversation_id)
        if message_id in (None, 0) or conversation_id in (None, 0):
            continue
        pairs.add((int(message_id), int(conversation_id)))

    if not pairs:
        return None
    if len(pairs) > 1:
        _raise_inbound_media_error(
            event,
            "ambiguous_prior_forwarded_message",
            spec=spec,
            bind_event=bind_event,
        )
    return next(iter(pairs))


# Refusals that are a property of the FILE, not of the moment. Meta will answer
# the same way on every pass, so a recovery that does not write them down pays a
# metadata request each time to be told the same thing — which is what made an
# unsupported container a permanent background cost.
#
# Everything else is a moment and is deliberately absent: a 5xx, a transport
# error, an expired signed link, an exhausted deadline, a missing access token,
# an unresolved conversation. A file that failed on one of those keeps NO row,
# which is what lets the next pass try it again.
_PERMANENT_MEDIA_REFUSAL_REASONS: Final[frozenset[str]] = frozenset(
    {
        "media_unsupported_mime",
        "media_unknown_mime",
        "media_too_large",
    }
)


# How long an attempt must have been outstanding before a recovery pass may
# treat it as abandoned. A claim taken a second ago is not a crashed delivery,
# it is a delivery: the worker that owns it may be mid-upload, and reconciling
# underneath it would read the conversation before Chatwoot finished writing.
_AUDIO_DELIVERY_RECOVERY_MIN_AGE_SEC: Final[int] = 120

# How many abandoned attempts one recovery pass settles. Bounded because the
# pass runs before an ordinary poll cycle and must not delay it, and because
# each row costs one Chatwoot read.
_AUDIO_DELIVERY_RECOVERY_BATCH = 20

# How long an event's own processing must have been under way before the
# continuation will finish a clip of it. The same number as above and for the
# same reason: work this young may be running right now.
#
# What separates "a worker stopped in the middle of this" from "a worker
# reserved it and has not reached it yet" is not this gap but the existence of
# `processing_started_at` at all — `lock_next_batch` commits a whole batch at
# once and stamps only the reservation, so an unbegun event reads NULL however
# long its reservation has been held.
_UNSTARTED_BATCH_MIN_PROCESSING_AGE_SEC: Final[int] = 120


async def _forward_audio_to_chatwoot(
    session: AsyncSession,
    event: WhatsAppEvent,
    *,
    phone_e164: str,
    phone_number_id: object,
    media_id: object,
    media_mime_type: object,
    media_voice: bool,
    reply_to_provider_message_id: str | None,
    whatsapp_message_id: str | None,
    session_maker: async_sessionmaker[AsyncSession] | None = None,
) -> int | None:
    """Deliver ONE inbound WhatsApp audio into the operator's conversation."""
    return await _forward_media_to_chatwoot(
        session,
        event,
        spec=_AUDIO_MEDIA_SPEC,
        phone_e164=phone_e164,
        phone_number_id=phone_number_id,
        media_id=media_id,
        media_mime_type=media_mime_type,
        media_voice=media_voice,
        caption="",
        reply_to_provider_message_id=reply_to_provider_message_id,
        whatsapp_message_id=whatsapp_message_id,
        session_maker=session_maker,
    )


async def _forward_video_to_chatwoot(
    session: AsyncSession,
    event: WhatsAppEvent,
    *,
    phone_e164: str,
    phone_number_id: object,
    media_id: object,
    media_mime_type: object,
    caption: str,
    reply_to_provider_message_id: str | None,
    whatsapp_message_id: str | None,
    session_maker: async_sessionmaker[AsyncSession] | None = None,
    bind_event: bool = True,
) -> int | None:
    """Deliver ONE inbound WhatsApp video into the operator's conversation.

    ``caption`` is the clip's own caption, forwarded as the BODY of the same
    incoming message rather than as a second one, so the operator reads it next
    to the player. It is content, never a command: a clip captioned ``STOP``
    does not touch the customer's marketing consent.

    ``bind_event`` says whether this clip is the message the event row
    represents. See :func:`_forward_media_to_chatwoot`.
    """
    return await _forward_media_to_chatwoot(
        session,
        event,
        spec=_VIDEO_MEDIA_SPEC,
        phone_e164=phone_e164,
        phone_number_id=phone_number_id,
        media_id=media_id,
        media_mime_type=media_mime_type,
        media_voice=False,
        caption=caption,
        reply_to_provider_message_id=reply_to_provider_message_id,
        whatsapp_message_id=whatsapp_message_id,
        session_maker=session_maker,
        bind_event=bind_event,
    )


async def _forward_extra_inbound_videos(
    session: AsyncSession,
    event: WhatsAppEvent,
    *,
    actions: list[dict[str, Any]],
    primary: dict[str, Any],
    chatwoot_origin: bool,
) -> None:
    """Deliver every accepted clip EXCEPT the one the event row represents.

    Phase 2 of :func:`handle_event`. One Meta webhook can carry several
    messages, and the rest of the handler drives from ``actions[0]``: a delivery
    of ``[text, video]`` forwarded the text and dropped the clip, and
    ``[video A, video B]`` delivered A and dropped B. The customer saw a sent
    file and the operator never got it.

    Each clip is delivered on its OWN wamid, business route and reply context,
    read from its own action rather than from ``actions[0]``, and in payload
    order — so routing is resolved per clip exactly as it would be if the two
    had arrived in separate webhooks. Refused routes never reach here: the
    ingress verdict is applied per message by ``_actions_on_allowed_routes``
    before this runs, so a batch with one blocked clip delivers the others and
    not that one.

    None of these clips binds the event row: it has one ``whatsapp_message_id``
    and one ``chatwoot_message_id``, and those belong to the primary message.
    See :func:`_forward_media_to_chatwoot` for what an unbound delivery
    deliberately does not read or write, and for why its claim still records the
    event — that link is how the reply-context lookups prove the sender of a
    clip they are asked to quote.

    This function NEVER raises. Phase 1 has already written the primary
    message's outcome onto the row that ``process_one_event`` is about to
    commit, and a file that arrived beside it must not rewrite that verdict:
    not its ``error``, not its ids, not its status. A clip that fails is logged
    with the event id and the same redacted technical reason the bound path
    writes, and its claim keeps its own ``last_reason`` for the recovery pass,
    so the loss is diagnosable without being charged to another message. A
    per-message event outcome is the general batched-webhook rework, which is
    out of scope here.
    """
    extras = [candidate for candidate in actions if candidate.get("kind") == "video" and candidate is not primary]
    if not extras:
        return

    if chatwoot_origin:
        # A mirror of a message Meta already delivered is the SAME message.
        logger.info(
            "Skipping Chatwoot delivery for chatwoot-origin video event id=%s dedupe_key=%s clips=%s",
            event.id,
            safe_log_value(event.dedupe_key, limit=128),
            len(extras),
        )
        return

    for extra in extras:
        try:
            await _forward_video_to_chatwoot(
                session,
                event,
                phone_e164=str(extra["phone_e164"]),
                phone_number_id=extra.get("phone_number_id"),
                media_id=extra.get("media_id"),
                media_mime_type=extra.get("media_mime_type"),
                caption=nonempty_str(extra.get("media_caption")) or "",
                reply_to_provider_message_id=extra.get("reply_to_provider_message_id"),
                whatsapp_message_id=extra.get("whatsapp_message_id"),
                bind_event=False,
            )
        except Exception as exc:
            # Already logged with its own reason by the delivery path; this line
            # ties it to the delivery it arrived in and records that the event's
            # verdict is about a different message. `exc` carries the same
            # redacted technical string — never a token, a signed URL, a phone
            # number, a caption or a byte of the file.
            logger.warning(
                "inbound_video: a clip in a batched delivery was not delivered event_id=%s detail=%s",
                event.id,
                safe_log_value(str(exc), limit=200),
            )


async def _forward_media_to_chatwoot(
    session: AsyncSession,
    event: WhatsAppEvent,
    *,
    spec: _InboundMediaSpec,
    phone_e164: str,
    phone_number_id: object,
    media_id: object,
    media_mime_type: object,
    media_voice: bool,
    caption: str,
    reply_to_provider_message_id: str | None,
    whatsapp_message_id: str | None,
    session_maker: async_sessionmaker[AsyncSession] | None = None,
    bind_event: bool = True,
) -> int | None:
    """Deliver ONE inbound WhatsApp media file into the operator's conversation.

    Inbound-only. Nothing is ever sent back to WhatsApp from here, no command is
    executed and no acknowledgement is produced: a customer sending a voice note
    or a clip is not a customer sending a word.

    Exactly-once comes from a durable CLAIM, not from a search
    ------------------------------------------------------------
    ``whatsapp_inbound_audio_deliveries`` holds one row per
    ``(Chatwoot installation, wamid)``, inserted before the POST in a
    transaction of its own. Its unique key is the right to create the message:
    one caller inserts it, everybody else is told to reconcile. One wamid is one
    Meta message, so that key is already the right scope for every media type.

    Asking Chatwoot "is it there already?" cannot do that job, and the two ways
    it fails are the two defects this path used to have:

    * a bounded page walk of a LONG conversation runs out of budget, and when
      that answer was allowed to block the POST, a customer's first recording
      never arrived in a busy chat. Raising the page budget only moves the
      number at which it happens;
    * an EMPTY answer moments after a timed-out POST is not proof that nothing
      was created — Chatwoot may still be committing the upload. Treating it as
      proof is how a lost response becomes a second attachment.

    So the bounded search survives in exactly one role: settling an attempt the
    claim already says was begun. It is never consulted on a first delivery, and
    it is always asked about the attachment TYPE the attempt recorded.

    The order of the steps, and why each one is where it is
    ------------------------------------------------------
    1. **This event, already settled.** A complete pair on the row means an
       earlier run of this event finished. Adopt it; make no request. A
       recorded REFUSAL is just as final and is read in the same place, before
       routing and before any fetch: no media, no page walk, no POST, and the
       original reason is what gets reported.
    2. **Another envelope of the same wamid.** A redelivery arrives as a new
       event row with its own ``dedupe_key``, so the wamid is the boundary.
    3. **A settled claim.** Covers the case the event rows cannot: the POST
       landed and the event transaction did not commit. No media is fetched.
    4. **Resolve the conversation, then fetch the media.** Both are safe reads,
       and the media read is bounded, retried once and deadline-capped in
       ``whatsapp_media``. Deliberately BEFORE the claim, so a stale link or an
       unsupported type never takes a claim it would then have to give back.
    5. **Claim, then POST.** Without the claim there is no POST at all.
    6. **Reconcile an unknown outcome.** A failure before sending, or a
       momentary refusal, releases the claim. A refusal of the FILE itself is
       written onto the claim instead, so these bytes are never fetched and
       uploaded again. For an ambiguous response, including HTTP 422, read the
       original conversation. If the message is still missing, keep the claim
       for the recovery pass.

    ``chatwoot_message_id`` and ``forwarded_chatwoot_conversation_id`` are
    written only after delivery is CONFIRMED, and ``chatwoot_conversation_id``
    is left alone — it means "this event came from Chatwoot", and populating it
    here would make a Meta-origin file look like a mirror of our own message.

    ``bind_event``: whether this file is the message the ``WhatsAppEvent`` row
    REPRESENTS. One webhook can carry several messages, and the row has one
    ``whatsapp_message_id``, one ``chatwoot_message_id`` and one
    ``forwarded_chatwoot_conversation_id`` — so at most one of them can be
    recorded there, and it is the one the rest of ``handle_event`` already
    treats as the event's own. For every other file in the same delivery
    ``bind_event`` is false, and then this function:

    * does NOT read the event's existing pair as its own. That shortcut is what
      would hand a second clip the FIRST clip's Chatwoot message id;
    * does NOT write the pair, the cleared error or a failure onto the row,
      so the first message's outcome survives intact;
    * records ``whatsapp_event_id=None`` on its claim, because the recovery
      pass reconciles an attempt against the event that CARRIES its ids, and
      this attempt's ids are not on that row. Two claims pointing at one event
      would otherwise both try to write it and the second would be refused as a
      conflict.

    Its exactly-once guarantee is untouched by any of that: the claim is keyed
    by ``(installation, wamid)``, so a redelivered or concurrent webhook and the
    recovery pass each resolve this file on its own wamid.

    ``session_maker`` is the factory the claim's own transactions come from. It
    must not be the caller's session: the event transaction rolls back on
    failure and the process can die mid-attempt, and the claim has to survive
    both — the same reason the inbound consent write has a transaction of its
    own.
    """
    maker = session_maker if session_maker is not None else SessionLocal

    wamid = _normalize_reply_context_id(whatsapp_message_id)
    if wamid is None:
        _raise_inbound_media_error(event, "missing_inbound_message_id", spec=spec, bind_event=bind_event)
    media = nonempty_str(media_id)
    if media is None:
        _raise_inbound_media_error(event, "missing_media_id", spec=spec, bind_event=bind_event)
    route_phone_number_id = nonempty_str(phone_number_id)
    if route_phone_number_id is None:
        # The media endpoint is scoped to the business number the message
        # actually arrived on. Without it there is nothing to scope the read to,
        # and guessing one from configuration could read another number's media.
        _raise_inbound_media_error(event, "missing_route_phone_number_id", spec=spec, bind_event=bind_event)

    # Only for the message this row represents. For any other file in the same
    # delivery the pair on the row belongs to somebody else, and reading it here
    # is precisely how a second clip would be reported as already delivered,
    # carrying the first clip's Chatwoot message id.
    settled_message_id = optional_chatwoot_id(event.chatwoot_message_id) if bind_event else None
    settled_conversation_id = optional_chatwoot_id(event.forwarded_chatwoot_conversation_id) if bind_event else None
    if settled_message_id not in (None, 0) and settled_conversation_id not in (None, 0):
        event.error = None
        logger.info(
            "%s: event already settled event_id=%s conversation_id=%s message_id=%s",
            spec.log_label,
            event.id,
            safe_log_value(settled_conversation_id, limit=32),
            safe_log_value(settled_message_id, limit=32),
        )
        return settled_message_id

    prior = await _prior_forwarded_inbound_ids(
        session, event, wamid=wamid, phone_e164=phone_e164, spec=spec, bind_event=bind_event
    )
    if prior is not None:
        prior_message_id, prior_conversation_id = prior
        _adopt_delivered_media(
            event,
            spec=spec,
            bind_event=bind_event,
            conversation_id=prior_conversation_id,
            message_id=prior_message_id,
            how="another envelope",
        )
        return prior_message_id

    # The attempt already on record is looked for BEFORE routing is resolved,
    # before a conversation is opened and before any media is fetched, because a
    # webhook redelivery must cost none of those. The client built here carries
    # no inbox on purpose: it is used only to ask the registry's question and,
    # if there is an outstanding attempt, to READ the conversation that attempt
    # named — and a Chatwoot conversation id is account-global, so reading one
    # does not depend on which inbox a client points at.
    lookup_client = ChatwootClient()
    try:
        installation_id = lookup_client.installation_id
        if installation_id is None:
            # Without a namespace the claim cannot be keyed, and without the
            # claim there is nothing stopping a redelivery from creating a
            # second attachment. Refuse rather than deliver unprotected.
            _raise_inbound_media_error(event, "delivery_claim_unavailable", spec=spec, bind_event=bind_event)

        recorded = await find_audio_delivery(
            maker,
            installation_id=installation_id,
            provider_message_id=wamid,
        )
        if recorded is not None and recorded.media_kind != spec.kind:
            # One wamid is one Meta message, so this cannot happen from Meta: it
            # would take a forged or re-used id. Refused rather than reasoned
            # about, because every branch below would then be acting on evidence
            # about a different file — adopting another type's message id, or
            # reconciling in a conversation chosen for it.
            _raise_inbound_media_error(
                event,
                f"recorded_attempt_kind_mismatch:{recorded.media_kind}",
                spec=spec,
                bind_event=bind_event,
                conversation_id=recorded.conversation_id,
            )
        if recorded is not None and recorded.chatwoot_message_id is not None:
            _adopt_delivered_media(
                event,
                spec=spec,
                bind_event=bind_event,
                conversation_id=recorded.conversation_id,
                message_id=recorded.chatwoot_message_id,
                how="recorded attempt",
            )
            return recorded.chatwoot_message_id
        if recorded is not None and recorded.refused:
            # The answer for this file is already written down, and it does not
            # change. So this costs what a redelivery of a refused file should
            # cost: no media read, no page walk of the conversation, no POST.
            #
            # Reconciling it would be worse than wasteful. No POST was ever
            # made, so the conversation answers "absent" on every pass — the one
            # answer that must never be read as permission to send.
            #
            # The reason carried forward is the ORIGINAL one. A redelivery
            # arriving after the supported set or the ceiling was changed must
            # still say why this file was refused when it was refused, rather
            # than re-deciding history against today's rules.
            _raise_inbound_media_error(
                event,
                f"recorded_refusal:{recorded.last_reason or 'unknown'}",
                spec=spec,
                bind_event=bind_event,
                conversation_id=recorded.conversation_id,
            )
        if recorded is not None:
            # An attempt was begun and never proven. Only the conversation IT
            # chose may be read: today's routing can legitimately resolve
            # somewhere else, and looking there would find nothing and invite a
            # second POST for a file the operator may already have.
            return await _settle_unknown_media_attempt(
                session=session,
                event=event,
                spec=spec,
                bind_event=bind_event,
                cw=lookup_client,
                maker=maker,
                installation_id=installation_id,
                wamid=wamid,
                conversation_id=recorded.conversation_id,
                reason_prefix="outstanding_attempt_unsettled",
            )
    finally:
        await lookup_client.aclose()

    destination = await _resolve_inbound_destination(
        session,
        event,
        phone_e164=phone_e164,
        reply_to_provider_message_id=reply_to_provider_message_id,
        action=spec.kind,
        bind_event=bind_event,
        # This refusal is why THIS file did not land, so it is recorded as this
        # delivery's own verdict rather than as an unrelated operation's — which
        # is what lets the proof of the same file, once the routing is
        # corrected, take the event out of `failed`.
        error_prefix=spec.error_prefix,
    )
    client_name = await _resolve_inbound_contact_name(session, destination, phone_e164=phone_e164)

    cw = ChatwootClient(inbox_id=destination.inbox_id) if destination.inbox_id is not None else ChatwootClient()
    try:
        if destination.exact_conversation_id is not None:
            conversation_id = destination.exact_conversation_id
        else:
            try:
                conversation_id = await cw.get_or_create_incoming_conversation(
                    phone_e164,
                    contact_name=client_name,
                )
            except Exception as exc:
                _raise_inbound_media_error(
                    event,
                    f"conversation_unresolved:{type(exc).__name__}",
                    spec=spec,
                    bind_event=bind_event,
                )

        try:
            retrieved = await spec.retrieve(
                media_id=media,
                phone_number_id=route_phone_number_id,
                declared_mime_type=media_mime_type,
                voice=media_voice,
            )
        except InboundMediaError as exc:
            if exc.reason in _PERMANENT_MEDIA_REFUSAL_REASONS:
                # Final, and written down so no later pass fetches this file
                # again. The conversation is already resolved here, which the
                # row needs; the refusals raised before routing — a missing
                # media id, wamid or route — cost no Meta request to reach, so
                # they need no row to stay cheap.
                await record_media_delivery_refusal(
                    maker,
                    installation_id=installation_id,
                    provider_message_id=wamid,
                    conversation_id=conversation_id,
                    media_kind=spec.kind,
                    inbox_id=cw.inbox_id,
                    whatsapp_event_id=event.id,
                    binds_event=bind_event,
                    reason=exc.reason,
                    refused_at=utcnow(),
                )
            _raise_inbound_media_error(
                event, exc.reason, spec=spec, conversation_id=conversation_id, bind_event=bind_event
            )

        claim = await claim_audio_delivery(
            maker,
            installation_id=installation_id,
            provider_message_id=wamid,
            conversation_id=conversation_id,
            inbox_id=cw.inbox_id,
            # Recorded for EVERY file, bound or not. Two reasons, and the
            # second one is why this is not left NULL for an unbound clip:
            #
            # * a late confirmation can find its way back to this event even
            #   when the transaction below never commits and the event's own
            #   wamid column stays NULL;
            # * the event's payload is the only place a wamid is tied to the
            #   SENDER that sent it, and the reply-context lookups will not
            #   quote an attachment without proving that link. Dropping the
            #   link is what made a reply to the second clip resolve nothing.
            whatsapp_event_id=event.id,
            # Whether this attempt may write that event's ids. Only the message
            # the row represents may, so the recovery pass leaves the others
            # alone instead of reporting a permanent conflict on them.
            binds_event=bind_event,
            media_kind=spec.kind,
        )
        if claim is None:
            _raise_inbound_media_error(
                event, "delivery_claim_unavailable", spec=spec, conversation_id=conversation_id, bind_event=bind_event
            )

        if claim.media_kind != spec.kind:
            # Same impossibility as above, reached through the claim's own
            # conflict read rather than through the earlier lookup.
            _raise_inbound_media_error(
                event,
                f"concurrent_attempt_kind_mismatch:{claim.media_kind}",
                spec=spec,
                bind_event=bind_event,
                conversation_id=claim.conversation_id,
            )

        if claim.chatwoot_message_id is not None:
            _adopt_delivered_media(
                event,
                spec=spec,
                bind_event=bind_event,
                conversation_id=claim.conversation_id,
                message_id=claim.chatwoot_message_id,
                how="settled claim",
            )
            return claim.chatwoot_message_id

        if claim.refused:
            # The same final answer, reached through the conflict instead of
            # through the lookup above: another caller recorded the refusal
            # while this one was resolving routing and fetching the file. Only a
            # losing caller can see this — a granted claim is a row this call
            # just inserted — and it is NOT an unknown outcome, so the
            # conversation is not read and nothing is posted.
            _raise_inbound_media_error(
                event,
                f"concurrent_refusal:{claim.last_reason or 'unknown'}",
                spec=spec,
                bind_event=bind_event,
                conversation_id=claim.conversation_id,
            )

        if not claim.granted:
            # Somebody else began this delivery — another webhook envelope of
            # the same wamid, or a pass that died. Its outcome is unknown, so
            # the ORIGINAL conversation is read once. Never the one resolved
            # just now: re-resolving could name a different thread.
            return await _settle_unknown_media_attempt(
                session=session,
                event=event,
                spec=spec,
                bind_event=bind_event,
                cw=cw,
                maker=maker,
                installation_id=installation_id,
                wamid=wamid,
                conversation_id=claim.conversation_id,
                reason_prefix="concurrent_attempt_unsettled",
            )

        try:
            message_id = await cw.send_incoming_attachment(
                conversation_id,
                attachment=retrieved.content,
                filename=retrieved.filename,
                mime_type=retrieved.mime_type,
                source_id=wamid,
                # The caption rides on the SAME message as the file. Sent as
                # content, so Chatwoot renders one bubble with a player and the
                # customer's words under it instead of two bubbles the operator
                # has to associate by hand.
                content=caption,
            )
        except ChatwootAttachmentError as exc:
            if exc.final_refusal and spec.records_a_final_attachment_refusal:
                # Nothing was created, and nothing ever will be for these bytes:
                # the receiving side read the whole upload and refused the FILE,
                # not the moment. Recorded on the claim rather than released,
                # because releasing it would send the same file to Meta and to
                # Chatwoot again on every pass — the full download and the full
                # upload — for the same answer each time.
                await refuse_claimed_media_delivery(
                    maker,
                    installation_id=installation_id,
                    provider_message_id=wamid,
                    reason=f"attachment_refused:{exc.reason}",
                    refused_at=utcnow(),
                )
                _raise_inbound_media_error(
                    event,
                    f"attachment_refused:{exc.reason}",
                    spec=spec,
                    conversation_id=conversation_id,
                    bind_event=bind_event,
                )
            if not exc.outcome_unknown:
                # Delivery never happened, and the refusal is a moment — a rate
                # limit, a request that never left. A later webhook or pass can
                # safely try again, so the attempt is rolled back.
                await release_audio_delivery_claim(
                    maker,
                    installation_id=installation_id,
                    provider_message_id=wamid,
                )
                _raise_inbound_media_error(
                    event,
                    f"attachment_not_created:{exc.reason}",
                    spec=spec,
                    conversation_id=conversation_id,
                    bind_event=bind_event,
                )
            return await _settle_unknown_media_attempt(
                session=session,
                event=event,
                spec=spec,
                bind_event=bind_event,
                cw=cw,
                maker=maker,
                installation_id=installation_id,
                wamid=wamid,
                conversation_id=conversation_id,
                reason_prefix=f"attachment_outcome_unknown:{exc.reason}",
            )

        await settle_audio_delivery(
            maker,
            installation_id=installation_id,
            provider_message_id=wamid,
            chatwoot_message_id=message_id,
            settled_at=utcnow(),
        )
    finally:
        await cw.aclose()

    if bind_event:
        event.forwarded_chatwoot_conversation_id = conversation_id
        event.chatwoot_message_id = message_id
        event.error = None
    # Technical ids, the proven media type and the byte count only — never the
    # media id, the download URL, the phone number, the caption or the file.
    logger.info(
        "%s: forwarded to Chatwoot event_id=%s conversation_id=%s message_id=%s mime=%s bytes=%s%s",
        spec.log_label,
        event.id,
        safe_log_value(conversation_id, limit=32),
        safe_log_value(message_id, limit=32),
        retrieved.mime_type,
        retrieved.size_bytes,
        spec.log_details(retrieved, caption),
    )
    return message_id


def _adopt_delivered_media(
    event: WhatsAppEvent,
    *,
    spec: _InboundMediaSpec,
    conversation_id: int,
    message_id: int,
    how: str,
    bind_event: bool = True,
) -> None:
    """Record a file somebody else already delivered. No request, no POST.

    ``bind_event`` false means the event row represents another message of the
    same delivery, so the adoption is logged and nothing is written there.
    """
    if bind_event:
        event.forwarded_chatwoot_conversation_id = conversation_id
        event.chatwoot_message_id = message_id
        event.error = None
    logger.info(
        "%s: adopted an existing delivery event_id=%s conversation_id=%s message_id=%s source=%s",
        spec.log_label,
        event.id,
        safe_log_value(conversation_id, limit=32),
        safe_log_value(message_id, limit=32),
        how,
    )


async def _settle_unknown_media_attempt(
    *,
    session: AsyncSession,
    event: WhatsAppEvent,
    spec: _InboundMediaSpec,
    cw: ChatwootClient,
    maker: async_sessionmaker[AsyncSession],
    installation_id: str,
    wamid: str,
    conversation_id: int,
    reason_prefix: str,
    bind_event: bool = True,
) -> int:
    """Read the attempt's own conversation ONCE, and never post.

    Finding the message settles the claim and the event. Not finding it is not
    the opposite answer: an empty page straight after a timed-out POST is
    exactly what a Chatwoot that is still committing the upload looks like. So
    the reason is recorded on the claim, the event fails closed, and the
    recovery pass asks again later — with no second POST in between.

    The scan is the one for ``spec``'s attachment type. A message that carries
    the wamid but the other type's attachment is not this delivery and does not
    settle it.
    """
    lookup = await spec.find_message(cw, conversation_id, wamid)
    if lookup.message_id is not None:
        await settle_audio_delivery(
            maker,
            installation_id=installation_id,
            provider_message_id=wamid,
            chatwoot_message_id=lookup.message_id,
            settled_at=utcnow(),
        )
        _adopt_delivered_media(
            event,
            spec=spec,
            conversation_id=conversation_id,
            message_id=lookup.message_id,
            how="reconciled attempt",
            bind_event=bind_event,
        )
        return lookup.message_id

    reason = f"{reason_prefix}:{lookup.reason}"
    await record_audio_delivery_reason(
        maker,
        installation_id=installation_id,
        provider_message_id=wamid,
        reason=reason,
    )
    _raise_inbound_media_error(
        event,
        reason,
        spec=spec,
        conversation_id=conversation_id,
        bind_event=bind_event,
    )
    raise AssertionError("unreachable")  # pragma: no cover


async def recover_unstarted_batch_videos(
    *,
    session_maker: async_sessionmaker[AsyncSession] | None = None,
    now: datetime | None = None,
) -> int:
    """Deliver the clips a stopped worker never began, and nothing else.

    The gap this closes. ``run_poll_cycle`` locks a webhook carrying
    ``[video A, video B]`` and commits ``processing``. A is delivered and its
    claim is settled in a transaction of its own. The worker stops before B's
    attempt is even created, so the event transaction rolls back. Settling A
    then brings the event's own ids in line and marks it ``processed`` — and B,
    which nothing ever recorded, is delivered by nobody. The customer sent two
    files and the operator got one.

    Scoped to inbound VIDEO and to nothing else, which is the whole safety
    argument. This is not a retry of the event: the primary message's text is
    not forwarded again, no command is re-applied and no acknowledgement is sent
    back to the customer — re-running the webhook is exactly what would do that.
    Only ``_forward_video_to_chatwoot`` is called, and only for a clip that has
    no attempt on record at all.

    Candidates come from the PAYLOAD, not from the registry and not from the
    event's status, and both of those were defects rather than details:

    * a registry-backed list could never see ``[text, video]`` or
      ``[STOP, video]`` stopped while the clip was being fetched, because
      nothing had been recorded for that webhook at all — nor
      ``[A delivered by an earlier webhook, new B]``, where the only row for A
      belongs to that other event;
    * a status-backed list lost a clip to a single Meta 503. Proving the first
      clip moves the event to ``processed``, so filtering on ``processing``
      turned one transient failure into a permanent loss. A clip that failed
      before any POST keeps no row, and that — not the event's status — is what
      says it still has to be tried.

    Three outcomes are told apart, because treating any two of them alike loses
    a file or duplicates one:

    * **transient, before any POST** — no row. Tried again next pass.
    * **final refusal** — a ``refused_at`` row, written where the answer is a
      property of the file. Never fetched again.
    * **a POST whose result is unknown** — an unsettled row. Left alone here;
      the reconciliation reads the conversation it named before anything is
      repeated, and if it proves the POST never happened it deletes the row,
      which returns the clip to this pass.

    What is preserved, per message:

    * the ORDER — the clips are walked in payload order;
    * the original ROUTING VERDICT — ``_actions_on_allowed_routes`` applies the
      per-message decision the ingress recorded, so a clip on a refused route is
      never fetched here either;
    * the OWNERSHIP of the event's ids — a clip binds the row only if it is the
      message that row represents, so recovering an extra clip cannot move the
      primary message's Chatwoot ids. When it IS that message, the row is
      completed as well as paired: wamid, status and ``processed_at``, because
      an event left ``failed`` by a transient Meta error has no other way back
      to the truth once its clip is in Chatwoot.

    What it never runs ahead of is a live worker, and the webhook's age could
    not establish that: ``lock_next_batch`` reserves a whole batch in one
    committed transaction and then walks it one event at a time, holding no lock
    on the ones it has not reached. So candidacy is scoped by
    ``processing_started_at`` — when a worker TOOK the event — and an event
    still in ``received`` is never touched at all. The ``FOR UPDATE SKIP
    LOCKED`` read below then keeps this pass off the event a worker is inside
    right now. Even if every one of those guards were lost, exactly-once would
    hold: the claim's unique key decides who may POST. What would not hold is
    the ORDER, which is why they exist.

    Returns how many clips this pass delivered.
    """
    maker = session_maker if session_maker is not None else SessionLocal
    moment = now or utcnow()

    cw = ChatwootClient()
    try:
        installation_id = cw.installation_id
        if installation_id is None:
            return 0
        event_ids = await events_with_inbound_video(
            maker,
            installation_id=installation_id,
            started_before=moment - timedelta(seconds=_UNSTARTED_BATCH_MIN_PROCESSING_AGE_SEC),
            received_after=moment - timedelta(hours=_MEDIA_RECOVERY_HORIZON_HOURS),
            limit=_AUDIO_DELIVERY_RECOVERY_BATCH,
        )
    finally:
        await cw.aclose()

    delivered = 0
    for event_id in event_ids:
        try:
            delivered += await _continue_one_media_batch(
                maker,
                event_id=event_id,
                installation_id=installation_id,
            )
        except Exception as exc:
            # One stuck delivery must never stop the rest of the pass.
            logger.error(
                "inbound_video_recovery: continuing a batch failed event_id=%s error_type=%s",
                event_id,
                type(exc).__name__,
            )
        finally:
            # Examined, whatever came of it, so the next page starts with the
            # candidates this one did not reach. In its own transaction and in a
            # `finally`, because the candidate that cannot be finished is
            # precisely the one that would otherwise hold the front of every
            # page until its window expired.
            await touch_event_media_recovery_checked(maker, event_id=event_id, checked_at=utcnow())
    return delivered


async def _continue_one_media_batch(
    maker: async_sessionmaker[AsyncSession],
    *,
    event_id: int,
    installation_id: str,
) -> int:
    """Deliver the not-yet-started clips of ONE event. Own transaction.

    The event row is held for the whole pass, so when the clip delivered here is
    the event's OWN message its row is also brought in line — wamid, both
    Chatwoot ids, status and ``processed_at`` — by the same rules the settle
    pass uses. A clip that merely arrived beside it never touches any of that.
    """
    async with maker() as session:
        async with session.begin():
            event = (
                await session.execute(
                    select(WhatsAppEvent).where(WhatsAppEvent.id == event_id).with_for_update(skip_locked=True)
                )
            ).scalar_one_or_none()
            if event is None:
                # Held by a live worker, or gone. Either way not ours.
                return 0

            payload = event.payload or {}
            if not isinstance(payload, dict) or _is_operator_relay(payload) or _is_chatwoot_origin(event, payload):
                return 0

            actions = await _actions_on_allowed_routes(session, event, _extract_actions(payload))
            if not actions:
                return 0

            delivered = 0
            for candidate in actions:
                if candidate.get("kind") != "video":
                    continue
                wamid = _normalize_reply_context_id(candidate.get("whatsapp_message_id"))
                if wamid is None:
                    continue
                # "Not started" means no row at all. Every other state belongs
                # to somebody else: a settled row is proven, a refused row is
                # final, and an unsettled row is a POST whose result only the
                # reconciliation may decide — repeating it here is exactly how a
                # lost response becomes a second attachment.
                recorded = await find_audio_delivery(
                    maker,
                    installation_id=installation_id,
                    provider_message_id=wamid,
                )
                if recorded is not None:
                    continue

                binds_event = candidate is actions[0]
                # Read BEFORE the delivery, which clears it on success. Only
                # this value can say whether the error belonged to this clip or
                # to another operation of the same event.
                error_before = event.error
                try:
                    message_id = await _forward_video_to_chatwoot(
                        session,
                        event,
                        phone_e164=str(candidate["phone_e164"]),
                        phone_number_id=candidate.get("phone_number_id"),
                        media_id=candidate.get("media_id"),
                        media_mime_type=candidate.get("media_mime_type"),
                        caption=nonempty_str(candidate.get("media_caption")) or "",
                        reply_to_provider_message_id=candidate.get("reply_to_provider_message_id"),
                        whatsapp_message_id=candidate.get("whatsapp_message_id"),
                        bind_event=binds_event,
                    )
                except Exception as exc:
                    # Logged and left for the next pass. Raising would abandon
                    # the clips after this one and, for an unbound clip, would
                    # charge another message's row with a failure of its own.
                    #
                    # And the row keeps the verdict it had. This pass finishes
                    # files; it does not re-judge the webhook. The delivery path
                    # stamps its own reason on the event as it fails, and
                    # committing that here overwrote the reason the operation
                    # that really failed had left — a status update, a routing
                    # refusal — so two attempts at a clip were enough to erase
                    # why the event was failed at all.
                    event.error = error_before
                    # Unless the registry says this file is finished. A refused
                    # row for this wamid can only have been written by the
                    # attempt that just failed — an earlier one would have been
                    # found above and skipped — so it is this clip's final
                    # answer, and the event's own clip has no other way to
                    # report it. Left as "the verdict it had", the webhook kept
                    # a reason that was no longer true, or none at all, while
                    # the candidate list had rightly let it go: the clip HAS a
                    # row now, so no pass would ever look at it again.
                    if binds_event:
                        final = await find_audio_delivery(
                            maker,
                            installation_id=installation_id,
                            provider_message_id=wamid,
                        )
                        if final is not None and final.refused:
                            outcome = _refuse_media_event_row(
                                event,
                                wamid=wamid,
                                reason=final.last_reason,
                                conversation_id=final.conversation_id,
                                error_prefix=_VIDEO_MEDIA_SPEC.error_prefix,
                                error_before=error_before,
                            )
                            logger.info(
                                "inbound_video_recovery: a file refused for good closed its event "
                                "event_id=%s outcome=%s",
                                event.id,
                                outcome,
                            )
                    logger.warning(
                        "inbound_video_recovery: a clip of a stopped batch was not delivered event_id=%s detail=%s",
                        event.id,
                        safe_log_value(str(exc), limit=200),
                    )
                    continue

                delivered += 1
                if binds_event and message_id is not None:
                    # Where it landed is read off the DELIVERY's own row rather
                    # than off the event, whose pair this clip has only just
                    # written. The registry row is the record of what happened,
                    # and reading it also proves that the message this is about
                    # to put on the event is the one that was settled for this
                    # wamid.
                    settled = await find_audio_delivery(
                        maker,
                        installation_id=installation_id,
                        provider_message_id=wamid,
                    )
                    # The event's OWN clip is now proven, so the row has to say
                    # the whole truth about it and not just carry the pair the
                    # delivery wrote. Without this an event that was left
                    # `failed` by a Meta 503, or `processing` by a stop, stayed
                    # that way with its clip delivered: no wamid to resolve the
                    # next reply against, no `processed_at`, and a status that
                    # reports a loss that did not happen.
                    #
                    # In this transaction, which already holds the row — and
                    # applying the same rules the settle pass does, so an error
                    # from another operation keeps both its reason and its
                    # status. An extra clip never reaches here: its ids are not
                    # this row's, and its arrival must not restate the primary
                    # message's outcome.
                    if settled is not None and settled.chatwoot_message_id == message_id:
                        outcome = _settle_media_event_row(
                            event,
                            wamid=wamid,
                            conversation_id=settled.conversation_id,
                            message_id=message_id,
                            error_prefix=_VIDEO_MEDIA_SPEC.error_prefix,
                            error_before=error_before,
                        )
                        if outcome == "conflict":
                            logger.warning(
                                "inbound_video_recovery: event names another Chatwoot message event_id=%s",
                                event.id,
                            )
                logger.info(
                    "inbound_video_recovery: delivered a clip a stopped worker never began event_id=%s",
                    event.id,
                )

            return delivered


async def recover_inbound_audio_deliveries(
    *,
    session_maker: async_sessionmaker[AsyncSession] | None = None,
    now: datetime | None = None,
) -> int:
    """Finish inbound media deliveries that were begun and left unfinished.

    The narrow half of crash recovery, and narrow on purpose: it touches only
    ``whatsapp_inbound_audio_deliveries`` rows this installation claimed and the
    one ``whatsapp_events`` row each of them names. Every other event type keeps
    the recovery rules it already had, and nothing here ever POSTs.

    Audio and video attempts share the queue, and each row is finished as the
    type it RECORDED: the lookup is that type's, and so is the error prefix a
    late confirmation is allowed to clear. A row written before ``media_kind``
    existed reads back as audio, which is what it is.

    Two kinds of unfinished, because a settle alone leaves a second window open:

    * the outcome was never proven — the conversation the attempt named is read
      once, and a message found there settles the claim;
    * the outcome was proven and the EVENT does not say so — the POST landed and
      the event transaction never committed, or the process stopped between the
      registry write and the event update. The file is in Chatwoot while the
      event still looks like a failure, which is what makes the next text reply
      lose its native target.

    Bounded to :data:`_AUDIO_DELIVERY_RECOVERY_BATCH` rows a pass, and the
    cursor advances for EVERY row examined — including the ones it could not
    finish. Without that, twenty attempts that can never be confirmed would be
    re-read on every pass and the twenty-first would never be looked at.

    Returns how many attempts this pass brought to a finished state.
    """
    maker = session_maker if session_maker is not None else SessionLocal
    moment = now or utcnow()

    cw = ChatwootClient()
    try:
        installation_id = cw.installation_id
        if installation_id is None:
            return 0
        outstanding = await deliveries_needing_attention(
            maker,
            installation_id=installation_id,
            started_before=moment - timedelta(seconds=_AUDIO_DELIVERY_RECOVERY_MIN_AGE_SEC),
            limit=_AUDIO_DELIVERY_RECOVERY_BATCH,
        )
    finally:
        await cw.aclose()

    recovered = 0
    for attempt in outstanding:
        try:
            if await _recover_one_media_delivery(
                maker,
                attempt,
                installation_id=installation_id,
                moment=moment,
            ):
                recovered += 1
        except Exception as exc:
            # One stuck attempt must never stop the rest of the queue.
            #
            # Prefixed with the attempt's OWN kind, so this line stays under
            # `inbound_audio_recovery:` for an audio attempt — the prefix the
            # deployment's log filter watches — and under
            # `inbound_video_recovery:` for a clip. An attempt whose kind cannot
            # be read falls back to the audio prefix rather than to a new one
            # nobody is grepping for: a row that can no longer be classified is
            # exactly the row an operator must still see.
            spec = _MEDIA_SPEC_BY_KIND.get(attempt.media_kind, _AUDIO_MEDIA_SPEC)
            logger.error(
                "%s: attempt failed conversation_id=%s error_type=%s",
                spec.recovery_log_label,
                safe_log_value(attempt.conversation_id, limit=32),
                type(exc).__name__,
            )
        finally:
            # Advanced whatever happened: this is what keeps the bounded pass
            # moving through the queue instead of re-reading its head.
            await touch_audio_delivery_checked(
                maker,
                installation_id=installation_id,
                provider_message_id=attempt.provider_message_id,
                checked_at=moment,
            )
    return recovered


async def _recover_one_media_delivery(
    maker: async_sessionmaker[AsyncSession],
    attempt: AudioDeliveryAttempt,
    *,
    installation_id: str,
    moment: datetime,
) -> bool:
    """Prove one attempt's message if needed, then bring its event in line."""
    spec = _MEDIA_SPEC_BY_KIND.get(attempt.media_kind)
    if spec is None:
        # The registry only ever stores a kind from `MEDIA_KINDS` and the table
        # constrains the column, so this is unreachable from the writers that
        # exist. It is still not treated as audio: reconciling an unknown type
        # against the audio scan could settle a claim with somebody else's
        # message, and an attempt nobody can finish is the lesser harm.
        logger.error(
            "%s: attempt records an unknown media kind conversation_id=%s",
            _AUDIO_MEDIA_SPEC.recovery_log_label,
            safe_log_value(attempt.conversation_id, limit=32),
        )
        return False

    message_id = attempt.chatwoot_message_id
    if message_id is None:
        client = ChatwootClient(inbox_id=attempt.inbox_id) if attempt.inbox_id is not None else ChatwootClient()
        try:
            lookup = await spec.find_message(
                client,
                attempt.conversation_id,
                attempt.provider_message_id,
            )
        except Exception as exc:
            logger.warning(
                "%s: lookup failed conversation_id=%s error_type=%s",
                spec.recovery_log_label,
                safe_log_value(attempt.conversation_id, limit=32),
                type(exc).__name__,
            )
            return False
        finally:
            await client.aclose()

        if lookup.message_id is None:
            # Not found is not proof of absence, so the attempt stays on record
            # and nothing is posted. The next pass asks again.
            logger.info(
                "%s: still unproven conversation_id=%s reason=%s",
                spec.recovery_log_label,
                safe_log_value(attempt.conversation_id, limit=32),
                lookup.reason,
            )
            return False

        message_id = lookup.message_id
        await settle_audio_delivery(
            maker,
            installation_id=installation_id,
            provider_message_id=attempt.provider_message_id,
            chatwoot_message_id=message_id,
            settled_at=moment,
        )

    if attempt.whatsapp_event_id is None:
        # An attempt recorded before the event link existed. The message is
        # proven and there is nothing this pass can reconcile it with.
        logger.info(
            "%s: settled with no linked event conversation_id=%s message_id=%s",
            spec.recovery_log_label,
            safe_log_value(attempt.conversation_id, limit=32),
            safe_log_value(message_id, limit=32),
        )
        return True

    if not attempt.binds_event:
        # A second file from the same delivery. Its event is known — that is how
        # its sender is proven — but the row's ids belong to another message, so
        # proving THIS delivery is the whole job and the event is left exactly
        # as the message it represents left it. Reconciling anyway would be
        # refused as a conflict on every pass, for ever.
        logger.info(
            "%s: settled a delivery that does not bind its event event_id=%s conversation_id=%s message_id=%s",
            spec.recovery_log_label,
            attempt.whatsapp_event_id,
            safe_log_value(attempt.conversation_id, limit=32),
            safe_log_value(message_id, limit=32),
        )
        return True

    outcome = await _reconcile_audio_event(
        maker,
        event_id=attempt.whatsapp_event_id,
        wamid=attempt.provider_message_id,
        conversation_id=attempt.conversation_id,
        message_id=message_id,
        error_prefix=spec.error_prefix,
    )
    if outcome in _AUDIO_EVENT_RECONCILED_OUTCOMES:
        logger.info(
            "%s: reconciled event_id=%s conversation_id=%s message_id=%s outcome=%s",
            spec.recovery_log_label,
            attempt.whatsapp_event_id,
            safe_log_value(attempt.conversation_id, limit=32),
            safe_log_value(message_id, limit=32),
            outcome,
        )
        return True

    # Locked by a live worker transaction, gone, or holding a different message.
    # None of those is a success, and none of them licenses a POST.
    await record_audio_delivery_reason(
        maker,
        installation_id=installation_id,
        provider_message_id=attempt.provider_message_id,
        reason=f"event_not_reconciled:{outcome}",
    )
    logger.info(
        "%s: event not reconciled event_id=%s outcome=%s",
        spec.recovery_log_label,
        attempt.whatsapp_event_id,
        outcome,
    )
    return False


# The prefix `_raise_inbound_media_error` writes for the audio path, and the
# only error a late confirmation of an AUDIO delivery is allowed to clear. An
# event that failed for some other reason — including a video delivery's own
# failure — keeps its own error and its own status.
_AUDIO_EVENT_ERROR_PREFIX: Final = _AUDIO_MEDIA_SPEC.error_prefix

# Outcomes of `_reconcile_audio_event` that mean the event now agrees with the
# registry. Everything else is explicitly NOT a success — in particular a zero
# row count, which on its own says only that nothing was written.
_AUDIO_EVENT_RECONCILED_OUTCOMES: Final[frozenset[str]] = frozenset({"updated", "already_consistent"})

# Statuses a proven delivery may complete. `received` is deliberately absent:
# that event has not been claimed by a worker yet, and marking it processed
# would skip the handling it is still waiting for. `processing` is included
# because an interrupted media delivery leaves exactly that, and — unlike an
# operator relay — nothing else ever re-queues or finishes it.
_AUDIO_EVENT_UNFINISHED_STATUSES: Final[frozenset[str]] = frozenset({"failed", "processing"})


def _settle_media_event_row(
    event: WhatsAppEvent,
    *,
    wamid: str,
    conversation_id: int,
    message_id: int,
    error_prefix: str,
    error_before: str | None,
) -> str:
    """Make ONE already-locked event row agree with a proven media delivery.

    The rules, in one place, because two callers need exactly them and keeping
    two copies in step is not something a reviewer can check: the settle pass,
    which finds a proven attempt whose event never recorded it, and the
    continuation pass, which has just delivered that event's own clip itself.

    * the wamid is written as well as the Chatwoot pair. It is the other thing a
      rolled-back event transaction lost — ``handle_event`` stamps it inside
      that transaction — and without it the next text reply has nothing to
      resolve its ``in_reply_to`` against;
    * the event is COMPLETED when the delivery is proven and the event is still
      unfinished: ``failed`` with this delivery's own error, or ``processing``
      with no error at all, which is what an interrupted delivery leaves. An
      event carrying somebody ELSE'S error keeps its verdict, its status and
      that error — a proven file says nothing about an operation it knows
      nothing about, and laundering a failure is how a real problem stops being
      reported;
    * ``error_before`` is the error to judge by, passed in rather than read off
      the row, because the continuation's delivery path has already cleared it
      by the time this runs. That is also why a foreign error is written BACK:
      clearing it was right for the message being delivered and wrong for the
      operation that recorded it;
    * an event naming a DIFFERENT Chatwoot message is a conflict and is left
      untouched. Overwriting it would destroy the only record of whatever that
      was.

    Returns a named outcome rather than a row count, because a row count of
    zero is not an answer.
    """
    recorded_message_id = optional_chatwoot_id(event.chatwoot_message_id)
    if recorded_message_id not in (None, 0) and recorded_message_id != message_id:
        return "conflict"

    consistent = (
        recorded_message_id == message_id
        and optional_chatwoot_id(event.forwarded_chatwoot_conversation_id) == conversation_id
    )
    if not consistent:
        event.chatwoot_message_id = message_id
        event.forwarded_chatwoot_conversation_id = conversation_id
    if not event.whatsapp_message_id:
        event.whatsapp_message_id = wamid

    own_error = isinstance(error_before, str) and error_before.startswith(error_prefix)
    foreign_error = bool(error_before) and not own_error
    if own_error:
        event.error = None
    elif foreign_error:
        event.error = error_before

    finished = False
    if not foreign_error and event.status in _AUDIO_EVENT_UNFINISHED_STATUSES:
        # The delivery is proven, so the event is done. `processing` with no
        # error is the shape a crash leaves behind, and nothing else ever clears
        # it: the stale-`processing` recovery is scoped in SQL to operator-relay
        # payloads, so a media event would sit there for ever and no report
        # would count it.
        event.status = "processed"
        if event.processed_at is None:
            event.processed_at = utcnow()
        finished = True

    if own_error or finished or not consistent:
        return "updated"
    return "already_consistent"


def _refuse_media_event_row(
    event: WhatsAppEvent,
    *,
    wamid: str,
    reason: str | None,
    conversation_id: int | None,
    error_prefix: str,
    error_before: str | None,
) -> str:
    """Make ONE already-locked event row report a CONFIRMED final refusal.

    The other half of :func:`_settle_media_event_row`, and deliberately its
    mirror: a file that can never be delivered is as much an answer about this
    webhook as a file that was, and an event is finished either way. What is
    written is the reason the REGISTRY recorded, with the conversation that
    attempt named, so the row an operator reads says the same thing as the row
    the live handler would have left had the refusal come on the first try.

    What it never does:

    * touch the Chatwoot message id. Nothing was created — that is what a
      refusal means — so an empty id is the truth and the only truth here. It
      needs no conflict check of its own either: a clip that BINDS its event
      and still reached a POST cannot have a proven pair on that row, because
      the forward adopts one before it fetches or sends anything;
    * outrank somebody else's failure. An error from another operation keeps its
      reason AND its verdict, and the event stays unfinished, because a file
      nobody could upload says nothing about a status update that failed. Its
      own earlier reason — a transient Meta failure at the same clip — is what
      this replaces, and that is the point: it is the reason that is no longer
      true.

    Returns a named outcome, for the same reason the settle does: a row count
    cannot say which of these happened.
    """
    own_error = isinstance(error_before, str) and error_before.startswith(error_prefix)
    if error_before and not own_error:
        event.error = error_before
        return "kept_foreign_error"

    detail = reason or "attachment_refused"
    if conversation_id is not None:
        detail = f"{detail} conversation_id={conversation_id}"
    event.error = f"{error_prefix}{detail}"
    if not event.whatsapp_message_id:
        event.whatsapp_message_id = wamid
    if event.status in _AUDIO_EVENT_UNFINISHED_STATUSES:
        event.status = "failed"
        if event.processed_at is None:
            event.processed_at = utcnow()
    return "refused"


async def _reconcile_audio_event(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    event_id: int,
    wamid: str,
    conversation_id: int,
    message_id: int,
    error_prefix: str = _AUDIO_EVENT_ERROR_PREFIX,
) -> str:
    """Find ONE event row, lock it, and agree with a proven delivery.

    The transaction and the lock are this function's job; what "agree" means is
    :func:`_settle_media_event_row`'s, so the continuation pass applies exactly
    the same rules to an event it is holding already.

    ``error_prefix`` is what "its own error" means there, so a video
    confirmation clears only a video failure; it defaults to the audio prefix,
    which is the error every attempt written before ``media_kind`` existed left.

    Two outcomes are this function's own, and both are reasons a caller must not
    read a zero row count as done: the row may be LOCKED by a live worker
    transaction — read with ``SKIP LOCKED`` and told apart from a missing row by
    a second, lock-free read — or it may be gone.
    """
    async with session_maker() as session:
        async with session.begin():
            event = (
                await session.execute(
                    select(WhatsAppEvent).where(WhatsAppEvent.id == event_id).with_for_update(skip_locked=True)
                )
            ).scalar_one_or_none()
            if event is None:
                # SKIP LOCKED hides a locked row exactly as it hides a missing
                # one, so ask again without the lock to tell them apart.
                still_there = (
                    await session.execute(select(WhatsAppEvent.id).where(WhatsAppEvent.id == event_id))
                ).scalar_one_or_none()
                return "locked" if still_there is not None else "missing"

            return _settle_media_event_row(
                event,
                wamid=wamid,
                conversation_id=conversation_id,
                message_id=message_id,
                error_prefix=error_prefix,
                error_before=event.error,
            )


@dataclass(frozen=True)
class ReactionTarget:
    """The message an inbound WhatsApp reaction points at.

    ``kind`` decides how the reaction is rendered in Chatwoot:
    ``chatwoot_agent_message`` and ``inbound_whatsapp_event`` carry a real
    Chatwoot message id (native reply candidate); ``outbox_message`` is an
    automatic bot/outbox send without a Chatwoot message id (visible fallback);
    ``unknown`` is a safe fallback when nothing matched.

    ``outbox_is_automation`` marks a bot/automation Outbox row — the only kind
    whose Chatwoot counterpart is a private mirror note, so it is the only kind
    allowed to look for the versioned mirror marker. It never grants native
    status on its own: the marker still has to be proven in Chatwoot, and an
    accidentally populated ``chatwoot_message_id`` on a bot row remains no
    evidence at all.
    """

    kind: str
    provider_message_id: str | None = None
    chatwoot_conversation_id: int | None = None
    chatwoot_message_id: int | None = None
    outbox_id: int | None = None
    outbox_template_code: str | None = None
    outbox_record_id: int | None = None
    body_preview: str | None = None
    tenant_provider: str | None = None
    company_id: int | None = None
    tenant_error: str | None = None
    chatwoot_route: ChatwootRoute = ChatwootRoute.TENANT
    exact_conversation: bool = False
    outbox_is_automation: bool = False


async def _resolve_reaction_target(
    session: AsyncSession,
    reaction_target_provider_message_id: str | None,
    *,
    phone_e164: str | None,
) -> ReactionTarget:
    """Resolve the reacted-to wamid to its stored message, phone-scoped.

    Resolution order (altegio_bot has no separate agent-message table — operator
    replies are OutboxMessage rows carrying a Chatwoot message id):

    1. Operator OutboxMessage (``message_source='operator'``), matched by
       ``provider_message_id`` AND phone. A real Chatwoot id is a native reply
       candidate; otherwise it remains an authoritative Outbox fallback.
    2. Automatic/bot OutboxMessage matched by ``provider_message_id`` AND phone
       — visible fallback only, no native reply.
    3. Prior Meta-origin inbound WhatsAppEvent forwarded to Chatwoot, matched by
       ``whatsapp_message_id`` AND payload sender phone.
    4. Unknown fallback.

    OutboxMessage.provider_message_id is indexed but not unique, so the lookup is
    always phone-scoped; without a phone we never fall back to an unsafe
    provider_message_id-only OutboxMessage match.
    """
    if not reaction_target_provider_message_id:
        return ReactionTarget(kind="unknown", chatwoot_route=ChatwootRoute.GENERAL)

    # 1. Operator/agent OutboxMessage. The shared resolver proves its tenant via
    #    WhatsAppSender and detects duplicate provider collisions.
    operator_target = await _get_outbox_context_target(
        session,
        reaction_target_provider_message_id,
        phone_e164=phone_e164,
        operator=True,
        match_phone_variants=True,
    )
    if operator_target is not None:
        if operator_target.chatwoot_message_id is not None and operator_target.chatwoot_conversation_id is not None:
            return ReactionTarget(
                kind="chatwoot_agent_message",
                provider_message_id=reaction_target_provider_message_id,
                chatwoot_message_id=operator_target.chatwoot_message_id,
                chatwoot_conversation_id=operator_target.chatwoot_conversation_id,
                outbox_id=operator_target.outbox_id,
                outbox_template_code=operator_target.template_code,
                outbox_record_id=operator_target.record_id,
                body_preview=operator_target.body,
                tenant_provider=operator_target.tenant_provider,
                company_id=operator_target.company_id,
                tenant_error=operator_target.tenant_error,
                chatwoot_route=operator_target.chatwoot_route,
            )
        return ReactionTarget(
            kind="outbox_message",
            provider_message_id=reaction_target_provider_message_id,
            outbox_id=operator_target.outbox_id,
            outbox_template_code=operator_target.template_code,
            outbox_record_id=operator_target.record_id,
            body_preview=operator_target.body,
            tenant_provider=operator_target.tenant_provider,
            company_id=operator_target.company_id,
            tenant_error=operator_target.tenant_error,
            chatwoot_route=operator_target.chatwoot_route,
        )

    # 2. Automatic OutboxMessage (fallback only). Tenant identity comes from a
    #    linked MessageJob; the narrow identity-less producer contract proves
    #    General. No bot row can become a native agent target.
    bot_target = await _get_outbox_context_target(
        session,
        reaction_target_provider_message_id,
        phone_e164=phone_e164,
        operator=False,
        match_phone_variants=True,
    )
    if bot_target is not None:
        return ReactionTarget(
            kind="outbox_message",
            provider_message_id=reaction_target_provider_message_id,
            outbox_id=bot_target.outbox_id,
            outbox_template_code=bot_target.template_code,
            outbox_record_id=bot_target.record_id,
            body_preview=bot_target.body,
            tenant_provider=bot_target.tenant_provider,
            company_id=bot_target.company_id,
            tenant_error=bot_target.tenant_error,
            chatwoot_route=bot_target.chatwoot_route,
            outbox_is_automation=True,
        )

    # 3. Prior Meta-origin inbound WhatsAppEvent. The shared resolver requires
    #    wa:% origin, payload phone proof, and a consistent complete persisted
    #    Chatwoot message/conversation pair.
    prior_inbound = await _get_prior_inbound_context_target(
        session,
        reaction_target_provider_message_id,
        phone_e164=phone_e164,
    )
    if prior_inbound is not None:
        return ReactionTarget(
            kind="inbound_whatsapp_event",
            provider_message_id=reaction_target_provider_message_id,
            chatwoot_message_id=prior_inbound.chatwoot_message_id,
            chatwoot_conversation_id=prior_inbound.chatwoot_conversation_id,
            tenant_error=prior_inbound.tenant_error,
            exact_conversation=True,
        )

    # 4. Unknown fallback.
    return ReactionTarget(
        kind="unknown",
        provider_message_id=reaction_target_provider_message_id,
        chatwoot_route=ChatwootRoute.GENERAL,
    )


# Shown when the client REMOVES a reaction. Kept as a named constant because the
# fallback path reuses it below the visible quote.
_REACTION_REMOVED_TEXT = "Реакция удалена в WhatsApp"


def _reaction_display_text(emoji: str | None, target: ReactionTarget, *, native_ok: bool) -> str:
    """Visible Chatwoot text for an inbound reaction.

    A proven native target shows ONLY the emoji (or the removal line): Chatwoot
    renders its own preview of the original message above the bubble.

    Everything else falls closed to a visible short quote of the original text
    plus the emoji, so the operator sees the context without a false native
    link. The technical ``template_code`` is deliberately no longer part of the
    user-facing text — it stays in ``content_attributes`` for audit only.
    """
    reaction_line = emoji if emoji else _REACTION_REMOVED_TEXT
    if native_ok:
        return reaction_line
    if target.body_preview:
        return f"{_format_reply_context_prefix(target.body_preview)}\n\n{reaction_line}"
    if not emoji:
        return reaction_line
    if target.kind == "outbox_message":
        return f"{emoji} Реакция на отправленное сообщение WhatsApp"
    return f"{emoji} Реакция на сообщение в WhatsApp"


async def _prove_reaction_mirror_note_id(
    session: AsyncSession,
    cw: Any,
    *,
    conversation_id: int,
    reaction_target_provider_message_id: str | None,
) -> tuple[int | None, str | None]:
    """Best-effort proof of the private mirror note of a bot/automation send.

    Returns ``(chatwoot_message_id, source)``, or ``(None, None)`` when nothing
    was proven and the caller must keep its visible-quote fallback.

    Two sources, tried in this order:

    1. ``mirror_registry`` — the durable wamid → Message.id link recorded when the
       note was created, in THIS Chatwoot installation/account/generation. One
       indexed read, no history walk, so a busy conversation cannot hide a recent
       note. This is the path every note created after the registry landed takes,
       once a Chatwoot scope is configured. A row from another installation, or a
       legacy row with no scope at all, is refused and falls through below.
    2. ``mirror_scan`` — the legacy bounded Chatwoot scan, for notes posted before
       the registry existed. It stops as soon as it has proof and is capped by a
       page budget and one wall-clock deadline.

    Neither source is allowed to fail the reaction: a database or Chatwoot problem
    costs the native preview only, so every exception is swallowed here and only a
    stable technical reason is logged.
    """
    wamid = _normalize_reply_context_id(reaction_target_provider_message_id)
    if not wamid:
        return None, None

    recorded: int | None = None
    try:
        # SAVEPOINT, because this read runs inside the event's own transaction and
        # in PostgreSQL a failed statement aborts the whole transaction. The most
        # realistic failure is the registry table not existing yet — code deployed
        # ahead of its migration — and that must cost the native preview only, not
        # the event's own bookkeeping. Rolling back to the savepoint leaves the
        # outer transaction usable, so the legacy scan below still gets its turn.
        async with session.begin_nested():
            recorded = await find_recorded_mirror_message_id(
                session,
                # From the very client this reaction will be sent through, so the
                # namespace matches the one the writer composed.
                chatwoot_scope_id=getattr(cw, "scope_id", None),
                provider_message_id=wamid,
                chatwoot_conversation_id=conversation_id,
                marker_version=OUTBOUND_MIRROR_MESSAGE_KIND,
            )
    except Exception as exc:
        logger.debug(
            "reaction_context: mirror registry unavailable conversation_id=%s error_type=%s",
            safe_log_value(conversation_id, limit=32),
            type(exc).__name__,
        )
    if recorded is not None:
        return recorded, "mirror_registry"

    try:
        scanned = await cw.find_outbound_mirror_note(conversation_id, wamid)
    except Exception as exc:
        logger.debug(
            "reaction_context: mirror note scan unavailable conversation_id=%s error_type=%s",
            safe_log_value(conversation_id, limit=32),
            type(exc).__name__,
        )
        return None, None
    if isinstance(scanned, int) and not isinstance(scanned, bool) and scanned > 0:
        return scanned, "mirror_scan"
    return None, None


def _reaction_content_attributes(
    *,
    target: ReactionTarget,
    reaction_emoji: str | None,
    reaction_target_provider_message_id: str | None,
    whatsapp_message_id: str | None,
    destination_conversation_id: int,
    native_message_id: int | None,
    native_source: str | None,
) -> dict[str, Any]:
    """Build safe Chatwoot content_attributes for an inbound reaction.

    Native ``in_reply_to`` is set only from an already-proven
    ``native_message_id`` — either the target's own Chatwoot message id in this
    same conversation, or a mirror note proven by its versioned marker. A
    cross-conversation target is flagged instead and never threaded.  No PII /
    tokens / raw webhook are stored.
    """
    attrs: dict[str, Any] = {
        "whatsapp_event_type": "reaction",
        "whatsapp_reaction_emoji": reaction_emoji,
        "whatsapp_reaction_target_provider_message_id": reaction_target_provider_message_id,
        "whatsapp_reaction_message_id": whatsapp_message_id,
        "whatsapp_reaction_target_kind": target.kind,
    }

    if target.chatwoot_message_id is not None and target.chatwoot_conversation_id != destination_conversation_id:
        attrs["whatsapp_reaction_target_conversation_mismatch"] = True

    if native_message_id is not None:
        attrs["in_reply_to"] = native_message_id
        attrs["in_reply_to_external_id"] = reaction_target_provider_message_id
        attrs["whatsapp_reaction_native_source"] = native_source

    if target.kind == "outbox_message":
        attrs["whatsapp_reaction_target_outbox_id"] = target.outbox_id
        attrs["whatsapp_reaction_target_template_code"] = target.outbox_template_code
        attrs["whatsapp_reaction_target_record_id"] = target.outbox_record_id

    return attrs


async def _forward_reaction_to_chatwoot(
    session: AsyncSession,
    event: WhatsAppEvent,
    *,
    phone_e164: str,
    reaction_emoji: str | None,
    reaction_target_provider_message_id: str | None,
    whatsapp_message_id: str | None,
) -> int | None:
    """Mirror an inbound WhatsApp reaction into Chatwoot as an incoming message.

    Inbound-only: nothing is ever sent back to WhatsApp.  Native reply is used
    only when the reacted-to message has a Chatwoot message id in the same
    conversation; otherwise a visible fallback message is posted.
    """
    # Resolve the target and route before constructing any Chatwoot client.
    # Outbox targets use their authoritative tenant relation. A prior inbound
    # event uses its exact persisted conversation and bypasses inbox selection.
    # Only a genuinely unknown target may use the isolated General inbox.
    target = await _resolve_reaction_target(
        session,
        reaction_target_provider_message_id,
        phone_e164=phone_e164,
    )
    inbox_id: int | None = None
    exact_conversation_id: int | None = None
    destination_route = target.chatwoot_route
    if target.exact_conversation:
        if target.tenant_error is not None:
            _raise_inbound_tenant_route_error(event, target.tenant_error, action="reaction")
        exact_conversation_id = optional_chatwoot_id(target.chatwoot_conversation_id)
        exact_message_id = optional_chatwoot_id(target.chatwoot_message_id)
        if exact_conversation_id in (None, 0) or exact_message_id in (None, 0):
            _raise_inbound_tenant_route_error(
                event,
                "invalid_prior_inbound_conversation",
                action="reaction",
            )
    elif target.kind in {"chatwoot_agent_message", "outbox_message"}:
        inbox_id, routing_error = _inbound_target_inbox(
            chatwoot_route=target.chatwoot_route,
            tenant_provider=target.tenant_provider,
            company_id=target.company_id,
            tenant_error=target.tenant_error,
        )
        if routing_error is not None:
            _raise_inbound_tenant_route_error(event, routing_error, action="reaction")
    else:
        # Unknown reaction target: same evidence rules as a contextless text.
        affinity_inbox, affinity_route, affinity_error = await _inbound_affinity_inbox(session, phone_e164)
        if affinity_error is not None:
            _raise_inbound_tenant_route_error(event, affinity_error, action="reaction")
        if affinity_inbox is not None:
            inbox_id = affinity_inbox
            destination_route = affinity_route
        else:
            inbox_id, routing_error = _inbound_general_inbox()
            if routing_error is not None:
                _raise_inbound_tenant_route_error(event, routing_error, action="reaction")

    if _inbound_mode_forces_general():
        # One-inbox display rollback, reactions included: never thread a
        # reaction into a conversation living in another inbox.
        exact_conversation_id = None
        destination_route = ChatwootRoute.GENERAL
        inbox_id, routing_error = _inbound_general_inbox()
        if routing_error is not None:
            _raise_inbound_tenant_route_error(event, routing_error, action="reaction")

    client_name: str | None = None
    if exact_conversation_id is None and destination_route is ChatwootRoute.TENANT:
        variants = _phone_variants(phone_e164)
        stmt = (
            select(Client.display_name)
            .where(Client.phone_e164.in_(variants))
            .where(Client.display_name.is_not(None))
            .limit(1)
        )
        if target.kind in {"chatwoot_agent_message", "outbox_message"}:
            stmt = stmt.where(
                Client.provider == target.tenant_provider,
                Client.company_id == target.company_id,
            )
        res = await session.execute(stmt)
        client_name = res.scalar_one_or_none()

    cw = ChatwootClient(inbox_id=inbox_id) if inbox_id is not None else ChatwootClient()
    try:
        if exact_conversation_id is not None:
            conversation_id = exact_conversation_id
        else:
            conversation_id = await cw.get_or_create_incoming_conversation(
                phone_e164,
                contact_name=client_name,
            )

        native_message_id: int | None = None
        native_source: str | None = None
        if target.chatwoot_message_id is not None and target.chatwoot_conversation_id == conversation_id:
            native_message_id = target.chatwoot_message_id
            native_source = "target_chatwoot_message"
        elif target.outbox_is_automation:
            # A bot/automation send exists in Chatwoot only as a private mirror
            # note, so its native target has to be proven: from the durable
            # registry for notes created after it landed, otherwise from the
            # bounded legacy scan. Notes older than the marker itself carry no
            # evidence at all and stay on the visible-quote fallback; there is no
            # backfill.
            native_message_id, native_source = await _prove_reaction_mirror_note_id(
                session,
                cw,
                conversation_id=conversation_id,
                reaction_target_provider_message_id=reaction_target_provider_message_id,
            )

        native_ok = native_message_id is not None
        content = _reaction_display_text(reaction_emoji, target, native_ok=native_ok)
        content_attributes = _reaction_content_attributes(
            target=target,
            reaction_emoji=reaction_emoji,
            reaction_target_provider_message_id=reaction_target_provider_message_id,
            whatsapp_message_id=whatsapp_message_id,
            destination_conversation_id=conversation_id,
            native_message_id=native_message_id,
            native_source=native_source,
        )

        message_id = await cw.send_message(
            conversation_id,
            content,
            message_type="incoming",
            content_attributes=content_attributes,
        )
    except Exception as exc:
        # Keep the persisted error free of URLs/tokens/response bodies.
        safe_error = f"Incoming reaction forwarding failed: {type(exc).__name__}"
        event.error = safe_error
        logger.warning(
            "chatwoot: reaction forward failed event_id=%s %s",
            event.id,
            type(exc).__name__,
        )
        raise RuntimeError(safe_error) from None
    finally:
        await cw.aclose()

    event.forwarded_chatwoot_conversation_id = conversation_id
    event.chatwoot_message_id = message_id
    # event.whatsapp_message_id is already stamped by the inbound action audit
    # path in handle_event (the reaction wamid), so it is not re-set here.
    event.error = None
    logger.info(
        "Forwarded WhatsApp reaction to Chatwoot event_id=%s conversation_id=%s message_id=%s "
        "target_kind=%s native_reply=%s native_source=%s",
        event.id,
        safe_log_value(conversation_id, limit=32),
        safe_log_value(message_id, limit=32),
        target.kind,
        native_ok,
        native_source,
    )
    return message_id


# Safe placeholder bodies for canceled operator-relay audit rows. The operator's
# original message text is intentionally never stored on these audit rows.
_OPERATOR_RELAY_CIRCUIT_CLOSED_BODY = "[operator relay canceled: Meta circuit closed]"
_OPERATOR_RELAY_TRANSIENT_BODY = "[operator relay canceled: Meta transient send error]"

# Canonical operator note for EVERY indeterminate outcome (immediate unknown,
# stale-sending recovery, crash recovery). It must never claim the message was
# not sent — an unknown outcome means Meta may have accepted it.
_OPERATOR_RELAY_UNKNOWN_NOTE = (
    "Die Zustellung dieser WhatsApp-Nachricht konnte technisch nicht eindeutig "
    "bestätigt werden. Bitte prüfe den Chatverlauf, bevor du die Nachricht erneut sendest."
)

# Deterministic rejection: here the app HAS a confirmed rejection from Meta, so —
# unlike the unknown note — it may state plainly that the customer did not get it.
_OPERATOR_RELAY_TEXT_FAILED_NOTE = (
    "❌ Die WhatsApp-Nachricht konnte nicht gesendet werden.\n"
    "Bitte prüfe die Kundendaten und kontaktiere den Kunden bei Bedarf auf einem anderen Weg."
)
_OPERATOR_RELAY_TEMPLATE_FAILED_NOTE = (
    "❌ Die Vorlage zum Wiederöffnen des WhatsApp-Dialogs konnte nicht gesendet"
    " werden. Die ursprüngliche Nachricht wurde nicht an WhatsApp zugestellt."
)
_OPERATOR_RELAY_CIRCUIT_PAUSED_NOTE = (
    "Meta/WhatsApp ist voruebergehend nicht erreichbar. Die Operator-Nachricht wurde nicht an WhatsApp gesendet."
)

# Note kinds persisted in Outbox.meta['private_note_kind']. The dispatcher builds
# the final text from the kind plus the row itself, so a note owed before a crash
# can still be reconstructed exactly after restart.
_NOTE_KIND_UNKNOWN = "unknown"
_NOTE_KIND_TEXT_FAILED = "text_failed"
_NOTE_KIND_TEMPLATE_FAILED = "template_failed"
_NOTE_KIND_TEMPLATE_SENT = "template_sent"
_NOTE_KIND_WINDOW_CLOSED = "window_closed"
_NOTE_KIND_CIRCUIT_PAUSED = "circuit_paused"

# Bounded retry for secondary actions. Chatwoot offers no idempotency key, so a
# retry after an unconfirmed send may duplicate a note; a duplicate note is far
# safer than silently losing the manual-review signal, but it must not loop.
_TERMINAL_ACTION_MAX_ATTEMPTS = 5

# Outbox states from which no further automatic send can happen. Only these carry
# pending secondary actions for the terminal-action dispatcher.
_TERMINAL_RELAY_STATUSES = ("sent", "failed", "canceled", "unknown", "delivered", "read")


# Named Markdown link appended to the window-closed note only. The operator sees
# the label, never the long percent-encoded query string.
_WINDOW_CLOSED_CLICK_TO_CHAT_LABEL = "Dem Kunden auf WhatsApp schreiben"


def _window_closed_click_to_chat_suffix(row: OutboxMessage) -> str:
    """Named Click-to-Chat link for the window-closed note, or "" when impossible.

    The link only opens WhatsApp with the composer prefilled — it sends nothing,
    and it does NOT bypass Meta's 24h customer service window: the message is
    then sent by the operator from their own WhatsApp, which Chatwoot may not
    audit. An unusable phone leaves the note without a link and logs a stable
    reason; the URL, the query string and the original text are never logged.
    """
    url = build_wa_click_to_chat_url(row.phone_e164, row.body)
    if url is None:
        logger.warning(
            "operator_relay: window-closed note without click-to-chat link outbox_id=%s reason=%s",
            row.id,
            "phone_unusable",
        )
        return ""
    return f"\n\n\U0001f4ac [{_WINDOW_CLOSED_CLICK_TO_CHAT_LABEL}]({url})"


def _relay_note_text(kind: str, row: OutboxMessage) -> str | None:
    """Rebuild the operator note text from the durable kind + the Outbox row."""
    if kind == _NOTE_KIND_UNKNOWN:
        return _OPERATOR_RELAY_UNKNOWN_NOTE
    if kind == _NOTE_KIND_TEXT_FAILED:
        return _OPERATOR_RELAY_TEXT_FAILED_NOTE
    if kind == _NOTE_KIND_TEMPLATE_FAILED:
        return _OPERATOR_RELAY_TEMPLATE_FAILED_NOTE
    if kind == _NOTE_KIND_CIRCUIT_PAUSED:
        return _OPERATOR_RELAY_CIRCUIT_PAUSED_NOTE
    if kind == _NOTE_KIND_WINDOW_CLOSED:
        return (
            "⚠️ Das 24h-WhatsApp-Fenster ist geschlossen."
            " Die Nachricht wurde nicht an WhatsApp zugestellt.\n"
            "Bitte warte, bis der Kunde erneut schreibt, oder wende dich direkt an ihn.\n\n"
            f'Originalnachricht:\n"{row.body}"' + _window_closed_click_to_chat_suffix(row)
        )
    if kind == _NOTE_KIND_TEMPLATE_SENT:
        return (
            "⚠️ Das 24h-WhatsApp-Fenster war geschlossen. Die ursprüngliche Nachricht"
            " wurde nicht direkt gesendet. Stattdessen wurde eine Vorlage gesendet, damit"
            " der Kunde den Dialog wieder öffnen kann.\n\n"
            f'Originalnachricht:\n"{row.body}"'
        )
    return None


def _pending_note_marker(kind: str, conversation_id: Any) -> dict[str, Any]:
    """Durable marker for a note owed AFTER the terminal state is committed.

    Written inside the same transaction as the terminal status, so a crash before
    the note is actually delivered still leaves a recoverable record of it.
    """
    if not (settings.chatwoot_operator_reopen_private_note_enabled and conversation_id):
        return {"private_note_kind": kind, "private_note_status": "disabled"}
    return {"private_note_kind": kind, "private_note_status": "pending", "private_note_attempts": 0}


def _pending_circuit_marker(outcome: RelayProviderOutcome) -> dict[str, Any]:
    """Durable marker for a Meta-circuit close owed after an indeterminate send."""
    if not (outcome.circuit_transient and settings.meta_circuit_breaker_enabled):
        return {"circuit_action_status": "not_required"}
    return {
        "circuit_action_status": "pending",
        "circuit_action_attempts": 0,
        "circuit_error_kind": outcome.error_kind,
        "circuit_error_code": outcome.error_code,
    }


# ===========================================================================
# Operator relay: durable, staged send lifecycle
# ---------------------------------------------------------------------------
# The relay is split into short, independently committed transactions so a
# durable send intent always exists on disk BEFORE the first Meta side effect,
# and no DB transaction / row lock is held across the network call:
#
#   Tx A  prepare  — lock event, idempotency check, validate/route, and either
#                    reach a terminal state (validation error / replay / a
#                    canceled audit row) or COMMIT an OutboxMessage(status=queued)
#                    linked to the source event; provider is NOT called yet.
#   Tx B  claim    — atomic conditional UPDATE queued → sending (+ attempt time),
#                    COMMIT. Only the worker whose UPDATE returned the row may
#                    call Meta.
#   --    execute  — safe_send / safe_send_template OUTSIDE any DB transaction,
#                    using only values read from the committed row.
#   Tx C  finalize — reload the row, confirm it is still 'sending', write the
#                    terminal outcome (sent / failed / unknown) and the source
#                    event state, COMMIT.
#
# The partial unique index on OutboxMessage.source_whatsapp_event_id is the last
# line of defence: one event can never spawn two send attempts, even if the
# event-status bookkeeping is imperfect or two workers race.
# ===========================================================================


@dataclass(frozen=True)
class RelayProviderOutcome:
    """Explicit classification of a single provider attempt.

    ``sent``    — Meta confirmed acceptance (a wamid is present).
    ``failed``  — deterministic rejection; the app is confident Meta did NOT
                  accept the message.
    ``unknown`` — the outcome cannot be proven (transient/indeterminate network
                  error, or crash around the call). Never auto-retried.
    """

    kind: str  # "sent" | "failed" | "unknown"
    provider_message_id: str | None = None
    error_kind: str | None = None
    error_code: str | None = None
    circuit_transient: bool = False


@dataclass(frozen=True)
class _PreparedRelay:
    """Result of Stage A.

    ``outbox_id`` set → a queued row to claim + execute (``send_type`` tells the
    execute stage which provider call to make). ``outbox_id`` None → terminal:
    nothing to send (validation error, replay, or a committed canceled audit row).
    ``terminal_outbox_id`` names a committed terminal row whose durable pending
    secondary actions still have to be dispatched.
    """

    outbox_id: int | None = None
    send_type: str | None = None
    terminal_outbox_id: int | None = None
    # PR-7.2: a General reply blocked because the branch could not be proven.
    # It owns no Outbox row — inventing one would need a company_id nobody
    # proved — so the note it still owes the operator travels here instead, and
    # is delivered after the transaction closes.
    blocked_note_conversation_id: int | None = None
    blocked_note_reason: str | None = None


@dataclass(frozen=True)
class _ClaimedRelay:
    """Immutable execution parameters read from the committed 'sending' row."""

    outbox_id: int
    event_id: int
    send_type: str  # "text" | "template"
    sender_id: int
    company_id: int
    phone_e164: str
    text: str
    reply_to_provider_message_id: str | None
    template_name: str | None
    language: str
    params: tuple[str, ...]
    conversation_id: Any


async def _run_pending_private_note(row: OutboxMessage) -> dict[str, Any]:
    """Deliver the note owed by ``row`` and return ONLY its meta updates.

    Never raises, never touches the primary lifecycle fields. A Chatwoot exception
    may carry a URL / token / response body, so only its class name is recorded.
    """
    meta = row.meta or {}
    kind = meta.get("private_note_kind")
    conversation_id = meta.get("chatwoot_conversation_id")
    text = _relay_note_text(kind, row) if kind else None
    attempts = int(meta.get("private_note_attempts") or 0) + 1
    stamp = {"private_note_attempts": attempts, "private_note_updated_at": utcnow().isoformat()}

    if text is None or not conversation_id or not settings.chatwoot_operator_reopen_private_note_enabled:
        return {**stamp, "private_note_status": "disabled"}

    cw = ChatwootClient()
    try:
        await cw.send_message(conversation_id, text, message_type="outgoing", private=True)
        logger.info(
            "operator_relay: private note sent outbox_id=%s kind=%s conv_id=%s",
            row.id,
            kind,
            safe_log_value(conversation_id, limit=32),
        )
        return {**stamp, "private_note_status": "sent"}
    except Exception as exc:
        err_type = type(exc).__name__
        exhausted = attempts >= _TERMINAL_ACTION_MAX_ATTEMPTS
        logger.warning(
            "operator_relay: private note failed outbox_id=%s kind=%s conv_id=%s error_type=%s attempts=%s",
            row.id,
            kind,
            safe_log_value(conversation_id, limit=32),
            err_type,
            attempts,
        )
        return {
            **stamp,
            "private_note_status": "failed" if exhausted else "pending",
            "private_note_error": err_type,
        }
    finally:
        await cw.aclose()


async def _run_pending_circuit_action(row: OutboxMessage) -> dict[str, Any]:
    """Close the Meta circuit owed by ``row`` and return ONLY its meta updates.

    Never raises and never calls a Meta *send* — it only records circuit state.
    """
    meta = row.meta or {}
    attempts = int(meta.get("circuit_action_attempts") or 0) + 1
    stamp = {"circuit_action_attempts": attempts, "circuit_action_updated_at": utcnow().isoformat()}
    try:
        await meta_circuit.close_meta_circuit(
            reason="operator_relay_transient_send_error",
            error_kind=meta.get("circuit_error_kind"),
            error_code=meta.get("circuit_error_code"),
            next_probe_at=utcnow() + timedelta(seconds=settings.meta_circuit_probe_initial_delay_seconds),
        )
        return {**stamp, "circuit_action_status": "completed"}
    except Exception as exc:
        exhausted = attempts >= _TERMINAL_ACTION_MAX_ATTEMPTS
        logger.error(
            "operator_relay: circuit action failed outbox_id=%s error_type=%s attempts=%s operation=circuit_close",
            row.id,
            type(exc).__name__,
            attempts,
        )
        return {
            **stamp,
            "circuit_action_status": "failed" if exhausted else "pending",
            "circuit_action_error": type(exc).__name__,
        }


async def _dispatch_terminal_actions_for(outbox_id: int) -> None:
    """Execute the durable pending secondary actions of ONE terminal Outbox row.

    The circuit action and the Chatwoot note are fully independent: each runs in
    its own guarded step, so a failure of one can never suppress the other. Only
    ``meta`` markers are updated — the primary ``status`` / ``error`` /
    ``provider_message_id`` describing the WhatsApp lifecycle are never touched,
    and no Meta *send* is ever issued from here.
    """
    async with SessionLocal() as session:
        row = await session.get(OutboxMessage, outbox_id)
        if row is None:
            return
        meta = row.meta or {}
        updates: dict[str, Any] = {}

        if meta.get("circuit_action_status") == "pending":
            updates.update(await _run_pending_circuit_action(row))

        if meta.get("private_note_status") == "pending":
            updates.update(await _run_pending_private_note(row))

    if not updates:
        return

    # Re-read under a short write transaction so the marker update never races
    # with (or clobbers) a concurrent primary-lifecycle write.
    async with SessionLocal() as session:
        async with session.begin():
            fresh = await session.get(OutboxMessage, outbox_id)
            if fresh is None:
                return
            fresh.meta = {**(fresh.meta or {}), **updates}

            # private_note_only is the one branch where the note IS the primary
            # user-facing result (no Meta send happens at all), so an established
            # product contract surfaces its failure on the source event. Even
            # here Outbox.error keeps the original cancel reason.
            if (
                updates.get("private_note_error")
                and (fresh.meta or {}).get("private_note_kind") == _NOTE_KIND_WINDOW_CLOSED
                and fresh.source_whatsapp_event_id is not None
            ):
                event = await session.get(WhatsAppEvent, fresh.source_whatsapp_event_id)
                if event is not None:
                    event.error = f"operator_relay: private note failed: {updates['private_note_error']}"


async def dispatch_pending_terminal_actions(*, limit: int | None = None) -> int:
    """Recover terminal operator rows whose secondary actions never ran.

    A crash between the finalize COMMIT and the side effects would otherwise lose
    the manual-review signal forever, because terminal rows are not revisited by
    any other recovery path. Bounded batch; never calls a Meta send.
    """
    batch = limit or settings.chatwoot_operator_relay_recovery_batch_size
    async with SessionLocal() as session:
        outbox_ids = list(
            (
                await session.execute(
                    select(OutboxMessage.id)
                    .where(
                        OutboxMessage.message_source == "operator",
                        OutboxMessage.status.in_(_TERMINAL_RELAY_STATUSES),
                        or_(
                            OutboxMessage.meta["private_note_status"].astext == "pending",
                            OutboxMessage.meta["circuit_action_status"].astext == "pending",
                        ),
                    )
                    .order_by(OutboxMessage.id.asc())
                    .limit(batch)
                )
            ).scalars()
        )

    dispatched = 0
    for outbox_id in outbox_ids:
        try:
            await _dispatch_terminal_actions_for(int(outbox_id))
            dispatched += 1
        except Exception as exc:
            logger.error(
                "operator_relay: terminal action dispatch failed outbox_id=%s error_type=%s operation=dispatch",
                outbox_id,
                type(exc).__name__,
            )
    return dispatched


def _mark_event_processed(event: WhatsAppEvent, error: str | None) -> None:
    event.status = "processed"
    event.processed_at = utcnow()
    event.error = error


def _existing_relay_replay(event: WhatsAppEvent, existing: OutboxMessage) -> _PreparedRelay:
    """Decide what to do when an Outbox already exists for this event (§9).

    Never calls the provider and never creates a second row. A still-``queued``
    row is returned for claim (crash-before-claim recovery); every terminal
    status maps the event to a stable marker; a ``sending`` row is left for the
    owning worker or stale recovery.
    """
    status = existing.status
    if status == "queued":
        return _PreparedRelay(
            outbox_id=existing.id,
            send_type=(existing.meta or {}).get("send_type"),
        )
    if status in ("sent", "delivered", "read"):
        _mark_event_processed(event, None)
    elif status == "failed":
        _mark_event_processed(event, "operator_relay: send failed (permanent)")
    elif status == "canceled":
        _mark_event_processed(event, "operator_relay: send canceled")
    elif status == "unknown":
        _mark_event_processed(event, "operator_relay: delivery outcome unknown")
    else:  # "sending": another worker owns the attempt, or stale recovery will.
        logger.info(
            "operator_relay: attempt already in progress event_id=%s outbox_id=%s — no re-send",
            event.id,
            existing.id,
        )
    return _PreparedRelay(outbox_id=None)


async def _prepare_operator_relay(event_id: int, provider: WhatsAppProvider) -> _PreparedRelay:
    """Stage A: validate, route, and commit a durable send intent (or terminal).

    Runs in a single short transaction holding a ``FOR UPDATE`` lock on the
    source event, so concurrent processing of the same event is serialized and
    the idempotency check is authoritative. The provider is never called here.
    """
    async with SessionLocal() as session:
        async with session.begin():
            event = (
                await session.execute(select(WhatsAppEvent).where(WhatsAppEvent.id == event_id).with_for_update())
            ).scalar_one_or_none()
            if event is None:
                return _PreparedRelay(outbox_id=None)

            # Idempotency: a prior attempt (any state) wins — never a 2nd send.
            existing = (
                await session.execute(
                    select(OutboxMessage)
                    .where(OutboxMessage.source_whatsapp_event_id == event_id)
                    .order_by(OutboxMessage.id.asc())
                    .limit(1)
                )
            ).scalar_one_or_none()
            if existing is not None:
                return _existing_relay_replay(event, existing)

            if not settings.chatwoot_operator_relay_enabled:
                logger.warning(
                    "operator_relay: event received but chatwoot_operator_relay_enabled=False event_id=%s",
                    event.id,
                )
                _mark_event_processed(event, "operator_relay: disabled by chatwoot_operator_relay_enabled")
                return _PreparedRelay(outbox_id=None)

            payload = event.payload or {}
            relay = mapping_or_empty(payload.get("_chatwoot_operator_relay"))
            phone_e164 = normalize_phone(relay.get("recipient_phone"))
            text = relay.get("text", "")
            conversation_id = relay.get("conversation_id")
            chatwoot_message_id = relay.get("message_id")
            phone_number_id = relay.get("phone_number_id")
            chatwoot_inbox_id = relay.get("chatwoot_inbox_id")
            agent_name = relay.get("agent_name", "")
            content_attributes = mapping_or_empty(relay.get("content_attributes"))

            cw_conversation_id = optional_chatwoot_id(conversation_id)
            cw_message_id = optional_chatwoot_id(chatwoot_message_id)
            reply_to_chatwoot_message_id = optional_chatwoot_id(relay.get("reply_to_chatwoot_message_id"))
            reply_context_audit: dict[str, Any] = {
                "reply_to_chatwoot_message_id": reply_to_chatwoot_message_id,
                "reply_to_provider_message_id": None,
                "reply_context_source": None,
                "reply_context_native": False,
            }
            if content_attributes:
                reply_context_audit["content_attributes"] = content_attributes

            # ── Validation (fail closed, stable non-PII markers) ──────────────
            if phone_e164 is None:
                logger.warning(
                    "operator_relay: invalid recipient_phone event_id=%s conv_id=%s msg_id=%s — skipping",
                    event.id,
                    safe_log_value(conversation_id, limit=32),
                    safe_log_value(chatwoot_message_id, limit=32),
                )
                _mark_event_processed(event, "operator_relay: invalid recipient_phone")
                return _PreparedRelay(outbox_id=None)

            if not (isinstance(text, str) and text.strip()):
                logger.warning(
                    "operator_relay: missing text conv_id=%s msg_id=%s — skipping",
                    safe_log_value(conversation_id, limit=32),
                    safe_log_value(chatwoot_message_id, limit=32),
                )
                _mark_event_processed(event, "operator_relay: missing text")
                return _PreparedRelay(outbox_id=None)

            single_inbox_route = False
            if _single_inbox_relay_armed():
                # PR-7.4 hotfix: one General inbox, one explicitly configured
                # sender. The branch map is off in this topology, so neither
                # the map lookup nor the affinity resolver can answer — and
                # neither is consulted.
                sender_id, company_id, routing_err = await _resolve_single_inbox_relay_sender(
                    session,
                    chatwoot_inbox_id=chatwoot_inbox_id,
                    phone_number_id=phone_number_id,
                )
                single_inbox_route = routing_err is None
            else:
                tenant_hint, hint_err = _company_hint_from_inbox(chatwoot_inbox_id)

                # PR-7.2: a reply typed in the validated General inbox.
                #
                # General is a real, separately validated inbox — not an arbitrary
                # unmapped one — but it is deliberately absent from the branch map,
                # so the lookup above ends in `inbox_mapping_missing` and the reply
                # dies there (production event 20794). Resolve the branch from the
                # customer's own proven history instead. An arbitrary unmapped
                # inbox keeps failing exactly as before.
                if hint_err == "operator_relay: inbox_mapping_missing":
                    tenant_hint, hint_err = await _general_relay_tenant_hint(
                        session,
                        chatwoot_inbox_id=chatwoot_inbox_id,
                        phone_e164=phone_e164,
                    )

                if hint_err is not None and hint_err.startswith(_GENERAL_AFFINITY_BLOCKED_PREFIX):
                    # Blocked General reply: terminal, no Meta, no sender, no
                    # Outbox — but the operator must be told, or they will assume
                    # the customer received it. The note is sent after commit.
                    logger.warning(
                        "operator_relay: general reply blocked event_id=%s conv_id=%s msg_id=%s err=%s",
                        event.id,
                        safe_log_value(conversation_id, limit=32),
                        safe_log_value(chatwoot_message_id, limit=32),
                        hint_err,
                    )
                    _mark_event_processed(event, hint_err)
                    # The obligation is committed with the terminal status, not
                    # merely held in memory: this event is now terminal `processed`
                    # with no Outbox, so nothing else would ever revisit it.
                    _stamp_blocked_note(event, _blocked_note_marker(hint_err))
                    return _PreparedRelay(
                        outbox_id=None,
                        blocked_note_conversation_id=optional_chatwoot_id(conversation_id),
                        blocked_note_reason=hint_err,
                    )

                if hint_err is not None:
                    logger.warning(
                        "operator_relay: inbox routing error conv_id=%s msg_id=%s inbox_id=%s: %s",
                        safe_log_value(conversation_id, limit=32),
                        safe_log_value(chatwoot_message_id, limit=32),
                        safe_log_value(chatwoot_inbox_id, limit=32),
                        hint_err,
                    )
                    _mark_event_processed(event, hint_err)
                    return _PreparedRelay(outbox_id=None)

                sender_id, company_id, routing_err = await _resolve_relay_sender(
                    session,
                    phone_number_id,
                    tenant_hint=tenant_hint,
                )

            if routing_err is not None:
                logger.warning(
                    "operator_relay: routing blocked conv_id=%s msg_id=%s phone_number_id=%s err=%s",
                    safe_log_value(conversation_id, limit=32),
                    safe_log_value(chatwoot_message_id, limit=32),
                    safe_log_value(phone_number_id, limit=32),
                    routing_err,
                )
                _mark_event_processed(event, routing_err)
                if routing_err.startswith(_SINGLE_INBOX_BLOCKED_PREFIX):
                    # Same debt as a blocked General reply, for the same reason:
                    # the reply looks delivered in Chatwoot and went nowhere. The
                    # obligation is committed with the terminal status, so a
                    # crash before the Chatwoot call leaves it recoverable.
                    _stamp_blocked_note(event, _blocked_note_marker(routing_err))
                    return _PreparedRelay(
                        outbox_id=None,
                        blocked_note_conversation_id=optional_chatwoot_id(conversation_id),
                        blocked_note_reason=routing_err,
                    )
                return _PreparedRelay(outbox_id=None)

            logger.info(
                "operator_relay: accepted event_id=%s conv_id=%s msg_id=%s pnid=%s sender_id=%s company_id=%s",
                event.id,
                safe_log_value(conversation_id, limit=32),
                safe_log_value(chatwoot_message_id, limit=32),
                safe_log_value(phone_number_id, limit=32),
                sender_id,
                company_id,
            )

            meta_provider = getattr(provider, "_primary", provider)
            now = utcnow()
            mode = settings.chatwoot_operator_closed_window_mode

            window_open, last_inbound_at = await is_whatsapp_customer_window_open(session, phone_e164, now)
            hours_since: float = (now - last_inbound_at).total_seconds() / 3600 if last_inbound_at else -1.0
            last_inbound_iso: str | None = last_inbound_at.isoformat() if last_inbound_at else None
            logger.info(
                "operator_relay: window_check conv_id=%s msg_id=%s window_open=%s hours_since=%.1f mode=%s",
                safe_log_value(conversation_id, limit=32),
                safe_log_value(chatwoot_message_id, limit=32),
                window_open,
                hours_since,
                mode,
            )

            def _new_outbox(**overrides: Any) -> OutboxMessage:
                base: dict[str, Any] = dict(
                    company_id=company_id,
                    client_id=None,
                    record_id=None,
                    job_id=None,
                    sender_id=sender_id,
                    phone_e164=phone_e164,
                    language="de",
                    provider_message_id=None,
                    scheduled_at=now,
                    sent_at=None,
                    message_source="operator",
                    chatwoot_conversation_id=cw_conversation_id,
                    chatwoot_message_id=cw_message_id,
                    source_whatsapp_event_id=event.id,
                )
                base.update(overrides)
                if single_inbox_route:
                    # Stamped here rather than at each call site so no branch of
                    # this function can forget it: the customer may later reply
                    # to any row that reached Meta, and `company_id` above is the
                    # TRANSPORT sender's company, not a proven tenant.
                    base["meta"] = outbox_meta_with_single_inbox_general_route(
                        mapping_or_empty(base.get("meta")),
                    )
                return OutboxMessage(**base)

            # ── Pre-send Meta circuit guard: never call Meta while paused ──────
            if settings.meta_circuit_breaker_enabled and await meta_circuit.should_pause_meta_sends(session=session):
                attempted = "text" if window_open else ("template" if mode == "reopen_template" else "text")
                cancel_meta: dict[str, Any] = {
                    "send_type": "none",
                    "attempted_send_type": attempted,
                    "cancel_reason": "meta_circuit_closed",
                    "circuit_action": "already_closed",
                    "circuit_state": "closed",
                    "event_id": event.id,
                    "provider": type(meta_provider).__name__,
                    "phone_number_id": phone_number_id,
                    "wa_window_open": window_open,
                    "last_meta_inbound_at": last_inbound_iso,
                    "closed_window_mode": mode,
                    "chatwoot_conversation_id": conversation_id,
                    "chatwoot_message_id": chatwoot_message_id,
                    "agent_name": agent_name,
                    **reply_context_audit,
                }
                if attempted == "template":
                    cancel_meta["template"] = settings.chatwoot_operator_reopen_template_name
                # The owed operator note is recorded durably in the SAME
                # transaction as the canceled row, so a crash before delivery
                # still leaves it recoverable.
                cancel_meta.update(_pending_note_marker(_NOTE_KIND_CIRCUIT_PAUSED, conversation_id))
                outbox = _new_outbox(
                    template_code="operator_relay",
                    body=_OPERATOR_RELAY_CIRCUIT_CLOSED_BODY,
                    status="canceled",
                    meta=cancel_meta,
                    error="Meta circuit closed: operator relay paused",
                )
                session.add(outbox)
                await session.flush()
                _mark_event_processed(event, "operator_relay: Meta circuit closed")
                logger.warning(
                    "operator_relay: Meta circuit closed; paused conv_id=%s outbox_id=%s company_id=%s",
                    safe_log_value(conversation_id, limit=32),
                    outbox.id,
                    company_id,
                )
                return _PreparedRelay(outbox_id=None, terminal_outbox_id=outbox.id)

            # ── Window open → durable queued free-form text intent ────────────
            if window_open:
                reply_to_provider_message_id: str | None = None
                if reply_to_chatwoot_message_id is not None:
                    target = await _get_whatsapp_reply_context_target(
                        session,
                        reply_to_chatwoot_message_id,
                        chatwoot_conversation_id=cw_conversation_id,
                        phone_e164=phone_e164,
                    )
                    if target is not None:
                        reply_to_provider_message_id = target.provider_message_id
                        reply_context_audit.update(
                            {
                                "reply_to_provider_message_id": target.provider_message_id,
                                "reply_context_source": target.source,
                                "reply_context_native": True,
                            }
                        )
                        logger.info(
                            "operator_relay: native reply context resolved conv_id=%s msg_id=%s source=%s",
                            safe_log_value(conversation_id, limit=32),
                            safe_log_value(chatwoot_message_id, limit=32),
                            target.source,
                        )
                    else:
                        logger.info(
                            "operator_relay: native reply context target not found conv_id=%s msg_id=%s reply_to=%s",
                            safe_log_value(conversation_id, limit=32),
                            safe_log_value(chatwoot_message_id, limit=32),
                            safe_log_value(reply_to_chatwoot_message_id, limit=32),
                        )

                outbox = _new_outbox(
                    template_code="operator_relay",
                    body=text,
                    status="queued",
                    meta={
                        "chatwoot_conversation_id": conversation_id,
                        "chatwoot_message_id": chatwoot_message_id,
                        "agent_name": agent_name,
                        "send_type": "text",
                        "wa_window_open": True,
                        "last_meta_inbound_at": last_inbound_iso,
                        "closed_window_mode": mode,
                        "reply_to_provider_message_id": reply_to_provider_message_id,
                        **reply_context_audit,
                    },
                )
                session.add(outbox)
                await session.flush()
                logger.info(
                    "operator_relay: direct text send attempt prepared event_id=%s outbox_id=%s company_id=%s",
                    event.id,
                    outbox.id,
                    company_id,
                )
                return _PreparedRelay(outbox_id=outbox.id, send_type="text")

            # ── Window closed + private_note_only → canceled audit, no Meta ────
            if mode == "private_note_only":
                outbox = _new_outbox(
                    template_code="operator_relay",
                    body=text,
                    status="canceled",
                    # Primary lifecycle error records the cancel reason; a later
                    # private-note failure must never overwrite it.
                    error="operator_relay: canceled (customer service window closed)",
                    meta={
                        "send_type": "none",
                        "attempted_send_type": "text",
                        "wa_window_open": False,
                        "last_meta_inbound_at": last_inbound_iso,
                        "closed_window_mode": mode,
                        "cancel_reason": "customer_service_window_closed",
                        "chatwoot_conversation_id": conversation_id,
                        "chatwoot_message_id": chatwoot_message_id,
                        "agent_name": agent_name,
                        **reply_context_audit,
                        **_pending_note_marker(_NOTE_KIND_WINDOW_CLOSED, conversation_id),
                    },
                )
                session.add(outbox)
                await session.flush()
                _mark_event_processed(event, None)
                logger.info(
                    "operator_relay: window closed, mode=private_note_only → canceled outbox_id=%s company_id=%s",
                    outbox.id,
                    company_id,
                )
                return _PreparedRelay(outbox_id=None, terminal_outbox_id=outbox.id)

            # ── Window closed + reopen_template → durable queued template ──────
            template_name = settings.chatwoot_operator_reopen_template_name
            language = settings.chatwoot_operator_reopen_template_language
            param_mode = settings.chatwoot_operator_reopen_template_param_mode
            contact_name = relay.get("contact_name") or phone_e164 or "Kunde"
            params: list[str] = [contact_name] if param_mode == "contact_name" else []

            outbox = _new_outbox(
                template_code="operator_reopen_template",
                language=language,
                body=text,
                status="queued",
                meta={
                    "send_type": "template",
                    "template": template_name,
                    "template_language": language,
                    "template_params": params,
                    "original_operator_text": text,
                    "chatwoot_conversation_id": conversation_id,
                    "chatwoot_message_id": chatwoot_message_id,
                    "agent_name": agent_name,
                    "wa_window_open": False,
                    "last_meta_inbound_at": last_inbound_iso,
                    "reopen_reason": "customer_service_window_closed",
                    "closed_window_mode": mode,
                    **reply_context_audit,
                },
            )
            session.add(outbox)
            await session.flush()
            logger.info(
                "operator_relay: reopen template send attempt prepared event_id=%s outbox_id=%s template=%s",
                event.id,
                outbox.id,
                safe_log_value(template_name, limit=64),
            )
            return _PreparedRelay(outbox_id=outbox.id, send_type="template")


@dataclass(frozen=True)
class _ClaimResult:
    """Outcome of Stage B.

    ``claimed`` set → this worker owns the single provider attempt.
    ``canceled_outbox_id`` set → the intent was no longer safe to send and was
    canceled instead; its durable pending note still has to be dispatched.
    Both None → another worker owns the attempt (or the row is not claimable).
    """

    claimed: _ClaimedRelay | None = None
    canceled_outbox_id: int | None = None


# Stable, non-sensitive cancel reasons for an intent that became unsafe between
# prepare and claim (crash/restart may put hours between the two).
_CLAIM_BLOCK_REASONS: dict[str, tuple[str, str, str | None]] = {
    # reason -> (Outbox.error, WhatsAppEvent.error, note kind)
    "operator_relay_disabled_before_claim": (
        "operator_relay: canceled (relay disabled before claim)",
        "operator_relay: canceled (relay disabled before claim)",
        None,  # the operator switched the feature off deliberately — no note spam
    ),
    "meta_circuit_closed_before_claim": (
        "operator_relay: canceled (Meta circuit closed before claim)",
        "operator_relay: Meta circuit closed",
        _NOTE_KIND_CIRCUIT_PAUSED,
    ),
    "customer_service_window_closed_before_claim": (
        "operator_relay: canceled (customer service window closed before claim)",
        "operator_relay: canceled (customer service window closed before claim)",
        _NOTE_KIND_WINDOW_CLOSED,
    ),
}


async def _relay_claim_block_reason(session: AsyncSession, row: OutboxMessage) -> str | None:
    """Re-check the live send gates for an intent that is about to be claimed.

    A queued intent may have been committed hours ago (crash/restart), so the
    world it was prepared in can be gone: the relay may have been switched off,
    the Meta circuit may have closed, and — decisively for a free-form text —
    the 24h customer service window may have expired, which would make sending
    it now a Meta policy violation. A closed window is expected and harmless for
    a committed reopen-template intent, so it is not re-checked there.
    """
    if not settings.chatwoot_operator_relay_enabled:
        return "operator_relay_disabled_before_claim"
    if settings.meta_circuit_breaker_enabled and await meta_circuit.should_pause_meta_sends(session=session):
        return "meta_circuit_closed_before_claim"
    if (row.meta or {}).get("send_type") != "template":
        window_open, _ = await is_whatsapp_customer_window_open(session, row.phone_e164, utcnow())
        if not window_open:
            return "customer_service_window_closed_before_claim"
    return None


async def _claim_operator_relay(outbox_id: int, event_id: int) -> _ClaimResult:
    """Stage B: revalidate the gates, then atomically claim queued → sending.

    The row is locked FOR UPDATE first, so the gate re-check and the state
    transition are decided under the same lock — a concurrent worker cannot slip
    a send in between them. The transition itself keeps its conditional
    ``WHERE status='queued'`` predicate, so exactly one worker can ever win it.
    """
    async with SessionLocal() as session:
        async with session.begin():
            locked = (
                await session.execute(select(OutboxMessage).where(OutboxMessage.id == outbox_id).with_for_update())
            ).scalar_one_or_none()
            if locked is None or locked.status != "queued":
                return _ClaimResult()

            block_reason = await _relay_claim_block_reason(session, locked)
            if block_reason is not None:
                outbox_error, event_error, note_kind = _CLAIM_BLOCK_REASONS[block_reason]
                conversation_id = (locked.meta or {}).get("chatwoot_conversation_id")
                locked.status = "canceled"
                locked.error = outbox_error
                new_meta = {**(locked.meta or {}), "cancel_reason": block_reason}
                if note_kind is not None:
                    new_meta.update(_pending_note_marker(note_kind, conversation_id))
                locked.meta = new_meta
                event = await session.get(WhatsAppEvent, event_id)
                if event is not None:
                    _mark_event_processed(event, event_error)
                logger.warning(
                    "operator_relay: queued intent canceled before claim outbox_id=%s event_id=%s reason=%s",
                    outbox_id,
                    event_id,
                    block_reason,
                )
                return _ClaimResult(canceled_outbox_id=outbox_id)

            now = utcnow()
            claimed_id = (
                await session.execute(
                    update(OutboxMessage)
                    .where(OutboxMessage.id == outbox_id, OutboxMessage.status == "queued")
                    .values(status="sending", attempt_started_at=now)
                    .returning(OutboxMessage.id)
                )
            ).scalar_one_or_none()
            if claimed_id is None:
                return _ClaimResult()

            row = await session.get(OutboxMessage, outbox_id)
            meta = row.meta or {}
            send_type = meta.get("send_type") or "text"
            claimed = _ClaimedRelay(
                outbox_id=row.id,
                event_id=event_id,
                send_type=send_type,
                sender_id=int(row.sender_id) if row.sender_id is not None else 0,
                company_id=int(row.company_id),
                phone_e164=row.phone_e164,
                text=row.body,
                reply_to_provider_message_id=meta.get("reply_to_provider_message_id"),
                template_name=meta.get("template"),
                language=row.language,
                params=tuple(meta.get("template_params") or []),
                conversation_id=meta.get("chatwoot_conversation_id"),
            )
    logger.info(
        "operator_relay: %s attempt claimed event_id=%s outbox_id=%s sender_id=%s",
        claimed.send_type,
        event_id,
        outbox_id,
        claimed.sender_id,
    )
    return _ClaimResult(claimed=claimed)


async def _execute_operator_relay(
    claimed: _ClaimedRelay,
    provider: WhatsAppProvider,
) -> RelayProviderOutcome:
    """Stage C: call Meta OUTSIDE any DB transaction and classify the outcome."""
    meta_provider = getattr(provider, "_primary", provider)
    if claimed.send_type == "template":
        wamid, err = await safe_send_template(
            provider=meta_provider,
            sender_id=claimed.sender_id,
            phone=claimed.phone_e164,
            template_name=claimed.template_name or "",
            language=claimed.language,
            params=list(claimed.params),
            company_id=claimed.company_id,
        )
    else:
        wamid, err = await safe_send(
            provider=meta_provider,
            sender_id=claimed.sender_id,
            phone=claimed.phone_e164,
            text=claimed.text,
            company_id=claimed.company_id,
            reply_to_provider_message_id=claimed.reply_to_provider_message_id,
        )

    if err is None:
        # A 2xx response with no usable wamid does NOT confirm acceptance — Meta
        # may have taken the message but we cannot prove it. Treat as unknown.
        if isinstance(wamid, str) and wamid.strip():
            return RelayProviderOutcome(kind="sent", provider_message_id=wamid)
        return RelayProviderOutcome(kind="unknown", error_kind="missing_wamid")

    # Pre-request deterministic guard: safe_send refused before any HTTP call, so
    # Meta definitely did NOT receive the message — this is a real failure, never
    # an indeterminate post-request outcome.
    if err == "Real send disabled":
        return RelayProviderOutcome(kind="failed", error_kind="real_send_disabled")

    # Conservative classification (raw error is never logged or persisted):
    #   transient network/5xx/rate-limit → unknown (+ circuit close);
    #   documented deterministic rejection → failed;
    #   everything else after a possible request → unknown (default).
    # The absence of a transient marker is NOT proof that Meta rejected the send.
    if is_transient_provider_error(err):
        error_kind, error_code = transient_error_reason(err)
        return RelayProviderOutcome(
            kind="unknown",
            error_kind=error_kind,
            error_code=error_code,
            circuit_transient=True,
        )
    if is_deterministic_meta_rejection(err):
        return RelayProviderOutcome(kind="failed", error_kind="permanent")
    return RelayProviderOutcome(kind="unknown", error_kind="indeterminate")


async def _finalize_operator_relay(claimed: _ClaimedRelay, outcome: RelayProviderOutcome) -> bool:
    """Stage D: persist the terminal outcome and source-event state in one tx.

    The durable markers for the secondary actions still owed (Chatwoot note,
    Meta-circuit close) are written in THIS SAME transaction, so a crash between
    this COMMIT and the side effects cannot lose the manual-review signal: no
    other recovery path revisits a terminal row, but the terminal-action
    dispatcher does.

    Returns True when this call actually finalized the row (it was still
    'sending'); False when another path already moved it (finalize must not
    overwrite a recovered 'unknown' with a late 'sent').
    """
    async with SessionLocal() as session:
        async with session.begin():
            row = (
                await session.execute(
                    select(OutboxMessage).where(OutboxMessage.id == claimed.outbox_id).with_for_update()
                )
            ).scalar_one_or_none()
            if row is None or row.status != "sending":
                return False
            event = (
                await session.execute(
                    select(WhatsAppEvent).where(WhatsAppEvent.id == claimed.event_id).with_for_update()
                )
            ).scalar_one_or_none()
            now = utcnow()

            conversation_id = (row.meta or {}).get("chatwoot_conversation_id")
            is_template = claimed.send_type == "template"

            if outcome.kind == "sent":
                row.status = "sent"
                row.provider_message_id = outcome.provider_message_id
                row.sent_at = now
                # Only the reopen-template success owes the operator a note; a
                # plain text send that succeeded needs no explanation.
                if is_template:
                    row.meta = {
                        **(row.meta or {}),
                        **_pending_note_marker(_NOTE_KIND_TEMPLATE_SENT, conversation_id),
                    }
                if event is not None:
                    _mark_event_processed(event, None)
            elif outcome.kind == "failed":
                # Deterministic rejection: Meta confirmed the customer did NOT get
                # it. Both paths owe the operator a note — Chatwoot already shows
                # the agent's message as sent, so without one the operator would
                # believe it was delivered.
                note_kind = _NOTE_KIND_TEMPLATE_FAILED if is_template else _NOTE_KIND_TEXT_FAILED
                row.status = "failed"
                row.error = "operator_relay: send failed (permanent)"
                row.meta = {
                    **(row.meta or {}),
                    "error_kind": outcome.error_kind,
                    **_pending_note_marker(note_kind, conversation_id),
                }
                if event is not None:
                    _mark_event_processed(event, "operator_relay: send failed (permanent)")
            else:  # unknown
                row.status = "unknown"
                row.error = "operator_relay: delivery outcome unknown"
                row.meta = {
                    **(row.meta or {}),
                    "manual_review_required": True,
                    "recovery_reason": "indeterminate_send_outcome",
                    "error_kind": outcome.error_kind,
                    "error_code": outcome.error_code,
                    **_pending_note_marker(_NOTE_KIND_UNKNOWN, conversation_id),
                    **_pending_circuit_marker(outcome),
                }
                if event is not None:
                    _mark_event_processed(event, "operator_relay: delivery outcome unknown")
    return True


async def _process_operator_relay_event(event_id: int, provider: WhatsAppProvider) -> None:
    """Drive the full staged relay lifecycle for one event.

    prepare (commit) -> claim (commit) -> execute (no tx) -> finalize (commit),
    then dispatch the secondary actions that the terminal commit recorded as
    pending. Those markers are durable, so if this process dies before (or
    during) the dispatch, production recovery still delivers them.
    """
    # prepare is retried once: the only way the FOR UPDATE serialization can be
    # defeated is a raced insert caught by the unique index, after which a retry
    # observes the existing row and takes the replay path.
    for _attempt in range(2):
        try:
            prepared = await _prepare_operator_relay(event_id, provider)
            break
        except IntegrityError:
            logger.info("operator_relay: concurrent prepare raced on unique index event_id=%s — retrying", event_id)
    else:
        return

    if prepared.terminal_outbox_id is not None:
        await _dispatch_terminal_actions_for(prepared.terminal_outbox_id)

    if prepared.blocked_note_conversation_id is not None:
        await _send_general_affinity_blocked_note(
            event_id,
            prepared.blocked_note_conversation_id,
            prepared.blocked_note_reason or "",
        )

    if prepared.outbox_id is None:
        return

    claim = await _claim_operator_relay(prepared.outbox_id, event_id)
    if claim.canceled_outbox_id is not None:
        # The intent was no longer safe to send (flag/circuit/window) and was
        # canceled instead; its owed operator note is durable and dispatched here.
        await _dispatch_terminal_actions_for(claim.canceled_outbox_id)
        return
    claimed = claim.claimed
    if claimed is None:
        return

    outcome = await _execute_operator_relay(claimed, provider)
    finalized = await _finalize_operator_relay(claimed, outcome)
    if not finalized:
        return

    _log_relay_outcome(claimed, outcome)
    await _dispatch_terminal_actions_for(claimed.outbox_id)


def _log_relay_outcome(claimed: _ClaimedRelay, outcome: RelayProviderOutcome) -> None:
    """Operational log for a committed terminal outcome (no PII, no raw error)."""
    if outcome.kind == "sent":
        logger.info(
            "operator_relay: %s sent outbox_id=%s sender_id=%s",
            claimed.send_type,
            claimed.outbox_id,
            claimed.sender_id,
        )
    elif outcome.kind == "failed":
        logger.warning(
            "operator_relay: %s send failed outbox_id=%s error_kind=permanent",
            claimed.send_type,
            claimed.outbox_id,
        )
    else:
        logger.warning(
            "operator_relay: %s send outcome unknown outbox_id=%s error_kind=%s error_code=%s — manual review",
            claimed.send_type,
            claimed.outbox_id,
            outcome.error_kind,
            outcome.error_code,
        )


async def recover_stale_operator_relay_sending(
    provider: WhatsAppProvider | None = None,
    *,
    now: datetime | None = None,
) -> int:
    """Move operator Outbox rows stuck in 'sending' past the threshold to 'unknown'.

    Never calls the provider and never returns a row to 'queued'. Each stale row
    becomes an explicit manual-review marker; the source event is closed with a
    stable, non-sensitive error. Returns the number of rows recovered.
    """
    now = now or utcnow()
    threshold = now - timedelta(seconds=settings.chatwoot_operator_relay_stale_sending_seconds)
    recovered = 0

    async with SessionLocal() as session:
        async with session.begin():
            rows = list(
                (
                    await session.execute(
                        select(OutboxMessage)
                        .where(
                            OutboxMessage.message_source == "operator",
                            OutboxMessage.status == "sending",
                            OutboxMessage.attempt_started_at.is_not(None),
                            OutboxMessage.attempt_started_at < threshold,
                        )
                        .with_for_update(skip_locked=True)
                    )
                ).scalars()
            )
            note_targets: list[int] = []
            for row in rows:
                conversation_id = (row.meta or {}).get("chatwoot_conversation_id")
                row.status = "unknown"
                row.error = "operator_relay: delivery outcome unknown"
                # The owed manual-review note is recorded durably in the SAME
                # transaction as the 'unknown' status.
                row.meta = {
                    **(row.meta or {}),
                    "manual_review_required": True,
                    "recovery_reason": "stale_sending_attempt",
                    **_pending_note_marker(_NOTE_KIND_UNKNOWN, conversation_id),
                }
                if row.source_whatsapp_event_id is not None:
                    event = await session.get(WhatsAppEvent, row.source_whatsapp_event_id)
                    if event is not None:
                        _mark_event_processed(event, "operator_relay: delivery outcome unknown")
                logger.warning(
                    "operator_relay: recovered stale sending attempt outbox_id=%s event_id=%s — marked unknown",
                    row.id,
                    row.source_whatsapp_event_id,
                )
                note_targets.append(int(row.id))
                recovered += 1

    for outbox_id in note_targets:
        await _dispatch_terminal_actions_for(outbox_id)

    return recovered


@dataclass
class RecoveryStats:
    """Counts from one operator-relay recovery cycle (for logs/metrics/tests)."""

    recovered_sending: int = 0
    recovered_processing: int = 0
    resumed_queued: int = 0
    dispatched_actions: int = 0


async def recover_stale_processing_events(*, now: datetime | None = None) -> int:
    """Reset operator events stuck in 'processing' with NO Outbox back to 'received'.

    A 'processing' operator event whose durable prepare never produced an Outbox
    was interrupted BEFORE any Meta side effect, so it is safe to re-pick. Events
    that already have ANY Outbox (queued/sending/terminal) are never touched here
    — those are resumed or recovered by the Outbox-driven paths. Bounded batch,
    ``FOR UPDATE SKIP LOCKED`` so two workers never reset the same event.

    The operator-relay predicate is evaluated IN SQL, before ORDER BY / LIMIT /
    FOR UPDATE, so older unrelated 'processing' rows can never fill the bounded
    batch and starve relay recovery (a relay event would then stay 'processing'
    forever). ``jsonb_typeof(payload->'_chatwoot_operator_relay') = 'object'`` is
    the exact SQL equivalent of :func:`_is_operator_relay` — the same marker
    ``process_one_event`` routes on — so the SQL filter and the Python guard can
    never disagree. The dedupe_key prefix is deliberately NOT used: it is a
    formatting convention, and ANDing it in would silently skip (and re-starve) a
    relay event whose key format ever changes.
    """
    now = now or utcnow()
    threshold = now - timedelta(seconds=settings.chatwoot_operator_relay_stale_processing_seconds)
    batch = settings.chatwoot_operator_relay_recovery_batch_size
    recovered = 0

    async with SessionLocal() as session:
        async with session.begin():
            has_outbox = exists(
                select(OutboxMessage.id).where(OutboxMessage.source_whatsapp_event_id == WhatsAppEvent.id)
            )
            is_operator_relay_sql = func.jsonb_typeof(WhatsAppEvent.payload[_OPERATOR_RELAY_MARKER_KEY]) == "object"
            rows = list(
                (
                    await session.execute(
                        select(WhatsAppEvent)
                        .where(
                            WhatsAppEvent.status == "processing",
                            WhatsAppEvent.processed_at.is_(None),
                            WhatsAppEvent.received_at < threshold,
                            is_operator_relay_sql,
                            ~has_outbox,
                        )
                        .order_by(WhatsAppEvent.received_at.asc())
                        .limit(batch)
                        .with_for_update(skip_locked=True)
                    )
                ).scalars()
            )
            for event in rows:
                # Defense in depth only — the authoritative filter ran in SQL above.
                if not _is_operator_relay(event.payload or {}):
                    continue
                event.status = "received"
                recovered += 1
                logger.warning(
                    "operator_relay: recovered stale processing event without outbox event_id=%s — re-queued",
                    event.id,
                )
    return recovered


async def resume_queued_operator_relay(provider: WhatsAppProvider, *, batch_size: int | None = None) -> int:
    """Resume committed 'queued' operator Outbox rows through the shared pipeline.

    Re-drives ``process_one_event`` for each queued row's source event: prepare
    sees the existing queued row and returns it for the atomic claim, so no second
    Outbox is created and only one worker's claim wins the single provider call.
    Per-row exceptions are isolated (class name only) so one bad row cannot stop
    the scan or crash the worker.
    """
    batch = batch_size or settings.chatwoot_operator_relay_recovery_batch_size
    async with SessionLocal() as session:
        event_ids = list(
            (
                await session.execute(
                    select(OutboxMessage.source_whatsapp_event_id)
                    .where(
                        OutboxMessage.message_source == "operator",
                        OutboxMessage.status == "queued",
                        OutboxMessage.source_whatsapp_event_id.is_not(None),
                    )
                    .order_by(OutboxMessage.id.asc())
                    .limit(batch)
                )
            ).scalars()
        )

    resumed = 0
    for event_id in event_ids:
        try:
            await process_one_event(int(event_id), provider)
            resumed += 1
        except Exception as exc:
            logger.error(
                "operator_relay: queued resume failed event_id=%s error_type=%s operation=resume_queued",
                event_id,
                type(exc).__name__,
            )
    return resumed


async def recover_operator_relay_lifecycle(
    provider: WhatsAppProvider,
    *,
    now: datetime | None = None,
) -> RecoveryStats:
    """Run the four independent operator-relay recovery actions (order matters):

      1. stale 'sending' → 'unknown' (never retried);
      2. stale 'processing' without Outbox → 'received' (re-preparable);
      3. committed 'queued' → revalidate gates, then claim/send once;
      4. terminal rows with pending secondary actions → dispatch them.

    Each action is isolated: a failure in one is logged by class name only and
    never prevents the others or crashes the worker.
    """
    stats = RecoveryStats()
    try:
        stats.recovered_sending = await recover_stale_operator_relay_sending(provider, now=now)
    except Exception as exc:
        logger.error("operator_relay: recovery step failed operation=stale_sending error_type=%s", type(exc).__name__)
    try:
        stats.recovered_processing = await recover_stale_processing_events(now=now)
    except Exception as exc:
        logger.error(
            "operator_relay: recovery step failed operation=stale_processing error_type=%s", type(exc).__name__
        )
    try:
        stats.resumed_queued = await resume_queued_operator_relay(provider)
    except Exception as exc:
        logger.error("operator_relay: recovery step failed operation=queued_resume error_type=%s", type(exc).__name__)
    try:
        # Terminal rows are revisited by no other path, so a crash between the
        # finalize COMMIT and its side effects would strand the manual-review
        # signal forever without this step.
        stats.dispatched_actions = await dispatch_pending_terminal_actions()
    except Exception as exc:
        logger.error(
            "operator_relay: recovery step failed operation=terminal_actions error_type=%s", type(exc).__name__
        )
    try:
        # 5. Blocked General replies whose warning never reached the operator.
        #    They own no Outbox, so step 4 cannot see them, and the event is
        #    already terminal, so steps 1-3 never revisit it.
        stats.dispatched_actions += await dispatch_pending_general_affinity_notes()
    except Exception as exc:
        logger.error(
            "operator_relay: recovery step failed operation=general_affinity_notes error_type=%s",
            type(exc).__name__,
        )

    if stats.recovered_sending or stats.recovered_processing or stats.resumed_queued or stats.dispatched_actions:
        logger.info(
            "operator_relay: recovery cycle recovered_sending=%s recovered_processing=%s "
            "resumed_queued=%s dispatched_actions=%s",
            stats.recovered_sending,
            stats.recovered_processing,
            stats.resumed_queued,
            stats.dispatched_actions,
        )
    return stats


async def apply_delivery_statuses(
    session_maker: async_sessionmaker[AsyncSession],
    *,
    event_id: int,
) -> str | None:
    """Record one delivery's status callbacks, in a transaction of its own.

    Why it is no longer inside the event transaction: that transaction goes on
    to acknowledge the customer over WhatsApp and to mirror messages into
    Chatwoot, and the callback path now declares its whole lock scope up front —
    every message identifier the payload names and the production batch headers
    behind them. Held across those calls, a slow external service blocked the
    batch header: another session asking for it with ``FOR UPDATE NOWAIT`` got
    ``55P03``, which is a refused claim, an acceptance that cannot be saved and
    an operator STOP that cannot be applied to the batch. Before this phase a
    ``sent`` callback took no such lock at all, so the regression was new.

    The scope itself is unchanged — all identifiers, whatever their status, in
    one order — because narrowing it is what the locks exist to prevent. What
    changed is that the transaction COMMITS and releases them before anything
    external happens.

    Returns the error to record on the event, or ``None``. A failure here is
    reported rather than raised for the same reason it was before: the old code
    failed the event and skipped the inbound half, and that outcome is kept.
    """
    async with session_maker() as session:
        async with session.begin():
            event = (
                await session.execute(select(WhatsAppEvent).where(WhatsAppEvent.id == event_id))
            ).scalar_one_or_none()
            if event is None:
                return None
            payload = event.payload or {}
            if not isinstance(payload, dict):
                return None
            if _is_operator_relay(payload) or _is_chatwoot_origin(event, payload):
                return None
            statuses = _extract_statuses(payload, event)
            if not statuses:
                return None
            logger.info(
                "status_webhook: received %d status update(s) event_id=%s",
                len(statuses),
                event_id,
            )
            try:
                run_ids = await _handle_delivery_statuses(session, event, statuses)
            except Exception as exc:
                logger.exception("WhatsApp delivery statuses failed id=%s", event_id)
                return str(exc)
            for run_id in run_ids:
                try:
                    await recompute_campaign_run_stats(session, run_id)
                except Exception as exc:
                    logger.warning(
                        "status_webhook: recompute failed run_id=%s err=%s",
                        run_id,
                        exc,
                    )
    return None


async def handle_event(
    session: AsyncSession,
    event: WhatsAppEvent,
    provider: WhatsAppProvider,
    *,
    projections: dict[str, CommandProjection] | None = None,
    statuses_handled: bool = False,
) -> None:
    """Act on one stored event: its primary message, then the rest of its clips.

    One Meta webhook can carry several messages, and everything below drives
    from ``actions[0]`` — so this splits into two phases, in payload order:

    1. :func:`_handle_primary_message`, unchanged, for the message the event row
       represents. It ends by writing that message's Chatwoot ids onto the row.
    2. :func:`_forward_extra_inbound_videos` for every OTHER accepted clip in
       the same delivery.

    The order is load-bearing, not cosmetic. A clip that quotes an earlier
    message of the same webhook resolves its reply context from that message's
    PROVEN Chatwoot ids, and those ids do not exist until phase 1 has finished;
    running the clips first made the operator see the second file above the
    first message and resolved the quote against a conversation nobody had
    confirmed yet. Phase 2 is also the only place that cannot be bypassed by one
    of phase 1's many ``return`` statements, which is how clips behind a text, a
    recording or a reaction were lost in the first place.

    A failure in phase 1 does NOT cancel phase 2, and is re-raised afterwards:
    the clips are independent messages, and one unusable primary must not cost
    the operator the rest of the delivery. Phase 2 never raises — see there.
    """
    payload = event.payload or {}
    if _is_operator_relay(payload):
        # Refused by phase 1 for durability reasons, and nothing in this
        # delivery is a customer's inbound file. Nothing to do in phase 2.
        await _handle_primary_message(
            session,
            event,
            provider,
            projections=projections,
            statuses_handled=statuses_handled,
        )
        return

    primary_failure: BaseException | None = None
    try:
        await _handle_primary_message(
            session,
            event,
            provider,
            projections=projections,
            statuses_handled=statuses_handled,
        )
    except Exception as exc:
        primary_failure = exc

    actions = await _actions_on_allowed_routes(session, event, _extract_actions(payload))
    if actions:
        await _forward_extra_inbound_videos(
            session,
            event,
            actions=actions,
            primary=actions[0],
            chatwoot_origin=_is_chatwoot_origin(event, payload),
        )

    if primary_failure is not None:
        raise primary_failure


async def _handle_primary_message(
    session: AsyncSession,
    event: WhatsAppEvent,
    provider: WhatsAppProvider,
    *,
    projections: dict[str, CommandProjection] | None = None,
    statuses_handled: bool = False,
) -> None:
    """Act on one stored event's PRIMARY message, inside the caller's transaction.

    ``projections`` is what ``process_one_event`` already committed onto the
    legacy cards, in its own transaction, before this one opened. Passed in
    rather than recomputed so the card state cannot be rolled back by an
    acknowledgement that fails here. ``None`` means nobody has done it yet —
    a direct caller — and it is then done in this transaction, by the same
    function, with the same compare-and-set.
    """
    payload = event.payload or {}

    # ------------------------------------------------------------------ #
    # 0. Operator relay: Chatwoot outgoing → Meta (Meta-first path)       #
    # ------------------------------------------------------------------ #
    # Operator relay is NOT handled inside this single-transaction path: it runs
    # a durable, multi-transaction pipeline (prepare/claim/execute/finalize) that
    # commits a send intent before the first Meta side effect. process_one_event
    # routes relay events there. Reaching here means a relay payload was handed to
    # the single-transaction handler directly — refuse to send (it cannot offer
    # durability) rather than fall through and risk a send-before-Outbox.
    if _is_operator_relay(payload):
        logger.warning(
            "operator_relay: reached single-transaction handle_event event_id=%s — "
            "must go through the durable pipeline; skipping",
            event.id,
        )
        return

    chatwoot_origin = _is_chatwoot_origin(event, payload)

    # ------------------------------------------------------------------ #
    # 1. Delivery status webhooks (value.statuses)                        #
    # ------------------------------------------------------------------ #
    # Statuses are deliberately NOT filtered by the sender-route allow list.
    # A status proves which message it is about by exact provider message id,
    # and the §46.3 evidence path checks it against the route that slot's one
    # attempt froze — a stronger check than the allow list, and one that does
    # not change meaning when the configuration does. Filtering here would
    # instead drop real delivered/read callbacks for messages this deployment
    # genuinely sent before its allow list was configured.
    # ``statuses_handled`` means ``apply_delivery_statuses`` has already
    # recorded them in a committed transaction of its own and released its
    # message and header locks, which is what keeps them out of the HTTP calls
    # further down. A direct caller that has not done that gets the historical
    # behaviour: statuses inside this transaction.
    statuses = [] if (chatwoot_origin or statuses_handled) else _extract_statuses(payload, event)
    if statuses:
        logger.info(
            "status_webhook: received %d status update(s) event_id=%s",
            len(statuses),
            event.id,
        )
        run_ids = await _handle_delivery_statuses(session, event, statuses)
        for run_id in run_ids:
            try:
                await recompute_campaign_run_stats(session, run_id)
            except Exception as exc:
                logger.warning(
                    "status_webhook: recompute failed run_id=%s err=%s",
                    run_id,
                    exc,
                )

    # ------------------------------------------------------------------ #
    # 2. Inbound messages (value.messages) — STOP/START, Chatwoot        #
    # ------------------------------------------------------------------ #
    actions = _extract_actions(payload)
    if not actions:
        return

    # The sender-route verdict of §46.4.1, read from what the ingress wrote
    # down — per MESSAGE — rather than re-decided here against today's
    # configuration. A refused message triggers none of what follows: not its
    # command, not its Chatwoot mirror, not its promo branch and not an
    # acknowledgement through the sender it named. The message that drives the
    # handling below is therefore the first ACCEPTED one.
    actions = await _actions_on_allowed_routes(session, event, actions)
    if not actions:
        logger.info("No message in event id=%s arrived on an accepted sender route", event.id)
        return

    # Every command in the delivery, before any early return below can skip
    # past it: a payload of [ordinary text, STOP] used to reach the Chatwoot
    # forward and return, leaving the refusal in the second message unrecorded.
    #
    # Chatwoot-origin events are excluded for the same reason they are excluded
    # from the single-command path further down: a mirror of a message Meta
    # already delivered is the SAME message, and applying it twice would double
    # the effect of a refusal and give a mirrored START a second attempt at
    # undoing one.
    command_flags: dict[str, CommandProjection] = {}
    if projections is not None:
        command_flags = projections
    elif not chatwoot_origin:
        command_flags = await _apply_inbound_command_flags(session, await _inbound_commands(session, event, actions))

    action = actions[0]
    cmd = action.get("cmd")
    phone_e164 = str(action["phone_e164"])
    phone_number_id = action.get("phone_number_id")
    text = action.get("text", "")
    reply_to_provider_message_id = action.get("reply_to_provider_message_id")

    sender_id, company_id = await _pick_sender(session, phone_number_id)

    # Audit: keep the inbound wamid of real Meta-origin messages.  Chatwoot
    # mirrors carry a synthetic Chatwoot message id there, so they are skipped.
    if not chatwoot_origin and action.get("whatsapp_message_id"):
        event.whatsapp_message_id = action["whatsapp_message_id"]

    # Inbound video: the clip this event REPRESENTS, delivered in its own
    # branch and in payload order. Every other clip in the same delivery is
    # handled by `handle_event` after this function returns — see there for why
    # the order matters.
    #
    # A caption is forwarded as the attachment's body and is never read as a
    # command, so a clip captioned STOP cannot withdraw consent.
    if action.get("kind") == "video":
        if chatwoot_origin:
            logger.info(
                "Skipping Chatwoot delivery for chatwoot-origin video event id=%s dedupe_key=%s",
                event.id,
                safe_log_value(event.dedupe_key, limit=128),
            )
            event.error = None
            return
        await _forward_video_to_chatwoot(
            session,
            event,
            phone_e164=phone_e164,
            phone_number_id=phone_number_id,
            media_id=action.get("media_id"),
            media_mime_type=action.get("media_mime_type"),
            caption=nonempty_str(action.get("media_caption")) or "",
            reply_to_provider_message_id=reply_to_provider_message_id,
            whatsapp_message_id=action.get("whatsapp_message_id"),
            bind_event=True,
        )
        return

    # Inbound reaction: mirror to Chatwoot and stop.  Must run before any
    # text/command/opt-out/promo/LLM logic so an emoji never triggers them, and
    # never sends anything back to WhatsApp.  Status webhooks above already ran.
    if action.get("kind") == "reaction":
        if chatwoot_origin:
            logger.info(
                "Skipping Chatwoot mirror for chatwoot-origin reaction event id=%s dedupe_key=%s",
                event.id,
                event.dedupe_key,
            )
            event.error = None
            return
        await _forward_reaction_to_chatwoot(
            session,
            event,
            phone_e164=phone_e164,
            reaction_emoji=action.get("reaction_emoji"),
            reaction_target_provider_message_id=action.get("reaction_target_provider_message_id"),
            whatsapp_message_id=action.get("whatsapp_message_id"),
        )
        return

    # Inbound audio: delivered to Chatwoot and nothing else. Before the
    # text/command branches for the same reason the reaction is — a recording
    # carries no text, so every one of them would read it as an empty message
    # and the audio would be dropped. Nothing is ever sent back to the customer
    # and no command can be triggered by a voice note.
    if action.get("kind") == "audio":
        if chatwoot_origin:
            logger.info(
                "Skipping Chatwoot delivery for chatwoot-origin audio event id=%s dedupe_key=%s",
                event.id,
                safe_log_value(event.dedupe_key, limit=128),
            )
            event.error = None
            return
        await _forward_audio_to_chatwoot(
            session,
            event,
            phone_e164=phone_e164,
            phone_number_id=phone_number_id,
            media_id=action.get("media_id"),
            media_mime_type=action.get("media_mime_type"),
            media_voice=action.get("media_voice") is True,
            reply_to_provider_message_id=reply_to_provider_message_id,
            whatsapp_message_id=action.get("whatsapp_message_id"),
        )
        return

    if text and cmd is None:
        if chatwoot_origin:
            logger.debug(
                "Skipping Chatwoot log for chatwoot-origin event dedupe_key=%s event_id=%s",
                safe_log_value(event.dedupe_key, limit=128),
                event.id,
            )
        else:
            await _forward_text_to_chatwoot(
                session,
                event,
                phone_e164=phone_e164,
                text=text,
                reply_to_provider_message_id=reply_to_provider_message_id,
            )

    if cmd is None:
        event.error = None
        return

    # Guard: Chatwoot-origin mirror events must not execute inbound commands.
    # The original Meta-origin event already handled the command; processing
    # its Chatwoot mirror causes duplicate acks and double opt-outs.
    if chatwoot_origin:
        logger.info(
            "Skipping inbound command handling for Chatwoot-origin event id=%s dedupe_key=%s",
            event.id,
            event.dedupe_key,
        )
        return

    # ── Promo lead funnel ────────────────────────────────────────────────────
    if cmd == "promo":
        if sender_id is None:
            event.error = "No sender found for incoming phone_number_id"
            return
        if settings.promo_lead_funnel_enabled:
            await handle_promo_command(
                session=session,
                event=event,
                phone_e164=phone_e164,
                text=text,
                sender_id=sender_id,
                company_id=company_id,
                provider=provider,
            )
        else:
            await handle_promo_info_command(
                session=session,
                event=event,
                phone_e164=phone_e164,
                text=text,
                sender_id=sender_id,
                company_id=company_id,
                provider=provider,
            )
        return

    projection: CommandProjection | None = None
    if cmd in ("stop", "start"):
        # Already applied above, for this address and for every other address
        # in the delivery. Read back here for the historical log line, which is
        # what an operator greps for — and for whether the ledger agreed, which
        # decides the acknowledgement below.
        projection = command_flags.get(phone_e164)

        logger.info(
            "wa_cmd=%s effective=%s sender_phone_number_id=%s sender_id=%s clients_updated=%s jobs_canceled=%s "
            "consent=%s agreed=%s event_id=%s",
            cmd,
            projection.command if projection is not None else "-",
            safe_log_value(phone_number_id, limit=32),
            sender_id,
            projection.clients_updated if projection is not None else 0,
            projection.jobs_canceled if projection is not None else 0,
            projection.ledger_state if projection is not None else "-",
            projection.agreed if projection is not None else "-",
            event.id,
        )
    else:
        logger.info(
            "wa_cmd=%s sender_phone_number_id=%s sender_id=%s event_id=%s",
            cmd,
            safe_log_value(phone_number_id, limit=32),
            sender_id,
            event.id,
        )

    if projection is not None and not projection.agreed:
        # The ledger did not honour this command, so there is nothing to
        # confirm. Telling a customer "you are subscribed again" while the
        # durable answer still says opted_out would be the one outcome §46.4.7
        # rules out by name — worse than silence, because it invites them to
        # expect messages that will never be sent. The reason is recorded for an
        # operator instead; an unverified deployment shows up here as
        # ``start_authenticity_unproven`` every time.
        event.error = f"Inbound command not honoured: {projection.refusal_reason}"
        logger.info(
            "wa_cmd=%s not acknowledged reason=%s event_id=%s",
            cmd,
            projection.refusal_reason,
            event.id,
        )
        return

    if sender_id is None:
        event.error = "No sender found for incoming phone_number_id"
        return

    # The acknowledgement answers the command that WON for this address, not the
    # one that happened to be first in the payload. A delivery of [START, STOP]
    # from one person leaves them opted out — the ledger says so and the card
    # says so — and the old code still replied "you are subscribed again",
    # because the text came from ``actions[0]`` while the refusal came from the
    # projection. §46.4.7 rules that out by name: nothing may confirm a
    # subscription when the settled state is a refusal.
    ack_cmd = projection.command if projection is not None else cmd
    ack = _ack_text(ack_cmd)
    msg_id, err = await safe_send(
        provider=provider,
        sender_id=sender_id,
        phone=phone_e164,
        text=ack,
        chatwoot_route=ChatwootRoute.GENERAL,
    )

    if err is not None:
        logger.warning(
            "Ack send failed sender_id=%s",
            sender_id,
        )
        event.error = f"Ack send failed: {err}"
        return

    now = utcnow()
    session.add(
        OutboxMessage(
            company_id=company_id,
            client_id=None,
            record_id=None,
            job_id=None,
            sender_id=sender_id,
            phone_e164=phone_e164,
            template_code=f"wa_cmd_{ack_cmd}",
            language="de",
            body=ack,
            status="sent",
            provider_message_id=msg_id,
            scheduled_at=now,
            sent_at=now,
            message_source="bot",
            meta=outbox_meta_with_chatwoot_route(
                {
                    "source": "inbound_command",
                    "command": ack_cmd,
                    "inbound_text": text,
                    "whatsapp_event_id": event.id,
                },
                ChatwootRoute.GENERAL,
            ),
        )
    )

    event.error = None
    logger.info(
        "Ack sent sender_id=%s msg_id=%s",
        sender_id,
        safe_log_value(msg_id, limit=64),
    )


async def process_one_event(
    event_id: int,
    provider: WhatsAppProvider,
) -> None:
    # Classify with a short read that holds no long lock. Operator relay must NOT
    # run inside the single event transaction below: it drives its own staged,
    # separately-committed pipeline so a durable send intent is on disk before
    # the first Meta side effect and no lock is held across the network call.
    async with SessionLocal() as peek:
        peeked = (await peek.execute(select(WhatsAppEvent).where(WhatsAppEvent.id == event_id))).scalar_one_or_none()
        if peeked is None:
            return
        is_relay = _is_operator_relay(peeked.payload or {})

    if is_relay:
        with perf_log("whatsapp_inbox_worker", "process_event", event_id=event_id, origin="operator_relay"):
            await _process_operator_relay_event(event_id, provider)
        return

    # The right to process this event, taken and committed before anything else
    # — see `begin_event_processing`. A reservation nobody ever began can be
    # handed back to the queue, so two worker runs may hold the same event; this
    # is what makes exactly one of them do the work, and what stops the other
    # from forwarding the customer's message or answering their STOP twice.
    if not await begin_event_processing(SessionLocal, event_id=event_id, started_at=utcnow()):
        logger.info("whatsapp_inbox: event already begun by another worker event_id=%s", event_id)
        return

    # §46.4.6-7 — the refusal is made durable FIRST, in a transaction of its own.
    #
    # Before the event transaction below rather than inside it, and that order is
    # the contract: a committed refusal cannot then be undone by an
    # acknowledgement that fails to send, by a Chatwoot outage, by an unhandled
    # exception in the handler, or by the process dying. The event transaction
    # rolls back on failure — the consent write has already landed.
    #
    # It also holds no lock across HTTP, because nothing in it makes an HTTP
    # request, and it is idempotent, so a recovery pass re-examining this event
    # and a restart both converge instead of double-applying.
    #
    # A failure HERE is deliberately allowed to propagate: it means the refusal
    # is not durable, the event stays `processing`/`received` for recovery, and
    # its receipts stay unresolved — which holds sends for those people rather
    # than letting an unread STOP look like permission.
    consent = await apply_inbound_consent(SessionLocal, event_id=event_id)
    if consent.applied or consent.refused:
        logger.info(
            "wa_consent: event_id=%s receipts=%s applied=%s refused=%s reasons=%s",
            event_id,
            consent.receipts,
            consent.applied,
            consent.refused,
            ",".join(sorted(set(consent.reasons))) or "-",
        )

    # And then the legacy projection, in a second transaction of its own, still
    # before the event transaction below. Two reasons it is here rather than
    # inside the handler:
    #
    # * durability — ``Client.wa_opted_out`` and the cancelled marketing jobs
    #   are what every existing sender reads, and leaving them inside the event
    #   transaction meant a failed acknowledgement rolled them back while the
    #   ledger kept its decision;
    # * no lock and no premise is held across HTTP — this transaction makes no
    #   network call at all, and the handler below makes them without holding
    #   anything consent-related.
    #
    # A failure here propagates for the same reason the consent write's does:
    # the receipts stay unresolved, which HOLDS sends for those people instead
    # of letting an unread refusal look like permission.
    projections = await project_inbound_commands(SessionLocal, event_id=event_id)

    # §46.3 — the delivery evidence, in a third transaction of its own, and for
    # a reason of its own: it is the only part of this path that locks voucher
    # batch headers, and the transaction below makes external calls. Committing
    # here releases the message and header locks before the first of them, so a
    # slow WhatsApp or Chatwoot response can no longer hold a batch against its
    # own executor.
    status_error = await apply_delivery_statuses(SessionLocal, event_id=event_id)

    with perf_log("whatsapp_inbox_worker", "process_event", event_id=event_id) as ctx:
        async with SessionLocal() as session:
            async with session.begin():
                stmt = select(WhatsAppEvent).where(WhatsAppEvent.id == event_id).with_for_update()
                res = await session.execute(stmt)
                event = res.scalar_one_or_none()
                if event is None:
                    return

                ctx.update(
                    company_id=event.company_id,
                    dedupe_key=event.dedupe_key,
                    chatwoot_conversation_id=event.chatwoot_conversation_id,
                    origin=_event_origin_for_metrics(event, event.payload or {}),
                )

                if status_error is not None:
                    # The statuses failed in their own transaction, so the
                    # inbound half is skipped and the event is failed — exactly
                    # what an exception in the status block used to do when both
                    # halves shared one transaction.
                    event.status = "failed"
                    event.processed_at = utcnow()
                    event.error = status_error
                    ctx.update(outcome=event.status)
                    return

                try:
                    await handle_event(
                        session,
                        event,
                        provider,
                        projections=projections,
                        statuses_handled=True,
                    )
                    event.status = "processed"
                    event.processed_at = utcnow()
                except Exception as exc:
                    event.status = "failed"
                    event.processed_at = utcnow()
                    event.error = str(exc)
                    logger.exception("WhatsApp event failed id=%s", event_id)

                ctx.update(outcome=event.status)


def _resolve_poll_sec(
    explicit: float | None,
    settings_value: float,
) -> float:
    return settings_value if explicit is None else explicit


@dataclass
class PollCycleStats:
    """Outcome of a single production poll iteration (for tests/observability)."""

    recovery: RecoveryStats | None = None
    # Inbound media deliveries (audio and video) the recovery pass finished.
    # Keeps its original name so the field an operator and the existing reports
    # already read does not change meaning under them.
    audio_deliveries_settled: int = 0
    # Clips of a stopped batch that this cycle delivered because nothing had
    # ever begun them.
    batch_videos_continued: int = 0
    processed: int = 0
    failed: int = 0


async def run_poll_cycle(
    provider: WhatsAppProvider,
    *,
    batch_size: int,
    run_recovery: bool,
) -> PollCycleStats:
    """One production poll iteration: optional recovery, then a normal batch.

    Recovery runs first so stale ``sending`` becomes ``unknown`` before anything
    is re-examined, stale ``processing`` events are re-queued, and committed
    ``queued`` intents are resumed. Every per-event failure is isolated: one
    operator relay can never terminate the loop or block later events, and the
    log carries only the event id, the exception class, and the operation — never
    the raw exception text.
    """
    stats = PollCycleStats()
    if run_recovery:
        stats.recovery = await recover_operator_relay_lifecycle(provider)
        # FIRST, and the order is load-bearing: this one only looks at events
        # still in `processing`, and the settle pass below is what takes them
        # out of it. Run the other way round, a webhook whose first clip was
        # proven would be marked `processed` by that pass and the clip nobody
        # had begun would never be delivered at all — which is the defect this
        # step exists for. It delivers inbound video only: no text is
        # re-forwarded, no command re-applied, nothing sent to the customer.
        try:
            stats.batch_videos_continued = await recover_unstarted_batch_videos()
        except Exception as exc:
            logger.error(
                "inbound_video_recovery: pass failed error_type=%s",
                type(exc).__name__,
            )

        # Narrow, read-only, and never a send: an inbound audio or video whose
        # POST landed while the worker was stopped is settled from the
        # conversation the attempt recorded, as the attachment type that attempt
        # recorded. A failure here must not cost the batch below, which is the
        # only thing that moves new events.
        try:
            stats.audio_deliveries_settled = await recover_inbound_audio_deliveries()
        except Exception as exc:
            # One pass covers both media kinds, so there is no single kind to
            # name — and the prefix stays the audio one because that is what the
            # deployment's log filter watches, and a pass that failed outright
            # is the first thing it has to show.
            logger.error(
                "%s: pass failed for all inbound media error_type=%s",
                _AUDIO_MEDIA_SPEC.recovery_log_label,
                type(exc).__name__,
            )

    async with SessionLocal() as session:
        async with session.begin():
            events = await lock_next_batch(session, batch_size)
            event_ids = [int(e.id) for e in events]

    for eid in event_ids:
        try:
            await process_one_event(eid, provider)
            stats.processed += 1
        except Exception as exc:
            stats.failed += 1
            logger.error(
                "operator_relay: event processing failed event_id=%s error_type=%s operation=process_one_event",
                eid,
                type(exc).__name__,
            )
    return stats


async def _sleep_unless_stopping(delay: float, stop_event: asyncio.Event | None) -> None:
    """Idle for *delay*, but wake immediately once shutdown is requested.

    A plain ``asyncio.sleep`` would hold the process for a whole polling
    interval after SIGTERM — dead time in a deploy window that is already
    fencing this worker off.
    """
    if stop_event is None:
        await asyncio.sleep(delay)
        return
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=delay)
    except asyncio.TimeoutError:
        pass


async def run_loop(
    provider: WhatsAppProvider,
    batch_size: int = 50,
    poll_sec: float | None = None,
    stop_event: asyncio.Event | None = None,
) -> None:
    """Claim batches of received events and process them until asked to stop.

    Shutdown contract, relied on by the PR-7.1 rollout that stops this worker to
    fence the delivery-retry producer:

      * the stop flag is checked ONLY before claiming a new batch — once
        ``lock_next_batch`` has committed ``received -> processing``, those ids
        belong to this process and are always drained;
      * a claimed batch is never pushed back to ``received`` and never failed
        just because a signal arrived;
      * the idle wait ends as soon as the flag is set.

    This matters more here than convenience: almost nothing recovers ordinary
    inbound messages or Meta status callbacks left in ``processing``.
    ``recover_stale_processing_events`` is scoped to Chatwoot operator-relay
    rows, and the normal claim takes back exactly one other shape — a
    reservation nobody ever BEGAN, on a Meta webhook carrying inbound video,
    once it is far too old to belong to a live worker (see
    :func:`lock_next_batch`). Anything a worker had already started is still
    stranded by design: the inbound-media continuation finishes the file, and
    re-running the webhook would answer the customer a second time.
    """
    effective_poll_sec = _resolve_poll_sec(poll_sec, settings.whatsapp_inbox_worker_poll_sec)
    logger.info(
        "WhatsApp inbox worker started. batch_size=%s poll=%ss",
        batch_size,
        effective_poll_sec,
    )

    # Startup recovery: reclaim anything a previous crash left stranded before
    # the first normal batch. Never fatal to the worker.
    try:
        await recover_operator_relay_lifecycle(provider)
    except Exception as exc:
        logger.error("operator_relay: startup recovery failed error_type=%s", type(exc).__name__)

    recovery_interval = settings.chatwoot_operator_relay_recovery_interval_seconds
    last_recovery = time.monotonic()

    while True:
        # Checked here and only here: past this point the batch is ours.
        if stop_event is not None and stop_event.is_set():
            logger.info("WhatsApp inbox worker shutdown requested; not claiming a new batch.")
            break

        run_recovery = (time.monotonic() - last_recovery) >= recovery_interval
        if run_recovery:
            last_recovery = time.monotonic()

        stats = await run_poll_cycle(provider, batch_size=batch_size, run_recovery=run_recovery)

        if stats.processed == 0 and stats.failed == 0:
            await _sleep_unless_stopping(effective_poll_sec, stop_event)

    logger.info("WhatsApp inbox worker stopped cleanly.")


def _install_stop_handlers(stop_event: asyncio.Event) -> None:
    """Route SIGTERM/SIGINT into *stop_event* instead of killing the process.

    ``docker compose stop`` sends SIGTERM; the default handler would abort the
    loop wherever it happened to be, stranding the claimed batch in
    ``processing``. Platforms without ``add_signal_handler`` keep the default.
    """
    loop = asyncio.get_running_loop()
    for signal_name in ("SIGTERM", "SIGINT"):
        sig = getattr(signal, signal_name, None)
        if sig is None:
            continue
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except (NotImplementedError, RuntimeError, ValueError):  # pragma: no cover - platform dependent
            logger.warning("Cannot install %s handler; graceful drain unavailable.", signal_name)


async def run_with_graceful_shutdown(provider: WhatsAppProvider, **kwargs: Any) -> None:
    """Entrypoint helper: install the handlers, then run the loop."""
    stop_event = asyncio.Event()
    _install_stop_handlers(stop_event)
    await run_loop(provider, stop_event=stop_event, **kwargs)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    raise SystemExit("Run as a script: python -m altegio_bot.scripts.run_whatsapp_inbox_worker")


if __name__ == "__main__":
    main()
