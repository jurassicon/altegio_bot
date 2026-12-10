"""Chatwoot API client – thin async wrapper around the Chatwoot REST API.

Only the methods required for the dual-write integration are implemented:
- get_or_create_contact      – upsert a contact by phone number
- get_or_create_conversation – open/reuse a conversation for a contact
- send_message               – post an outbound message to a conversation
- mirror_outbound_as_note    – mirror outbound message as a private agent note
- find_outbound_mirror_note  – legacy bounded scan for one outbound wamid
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol
from urllib.parse import quote, urlsplit

import httpx

from altegio_bot.chatwoot_headers import normalize_forwarded_proto
from altegio_bot.request_log_redaction import ensure_request_log_redaction
from altegio_bot.settings import settings

logger = logging.getLogger(__name__)


# Technical marker written on a bot/automation private mirror note so a later
# inbound WhatsApp reaction can prove WHICH Chatwoot message a Meta wamid became.
# The version suffix is part of the contract: an unknown or older value is never
# accepted as a native reply target.
OUTBOUND_MIRROR_MESSAGE_KIND = "whatsapp_outbound_mirror_v1"

# Conservative INTERNAL compatibility ceiling for a finished Click-to-Chat URL —
# not an official Meta limit. Meta publishes no maximum length for the wa.me
# prefill text. Above this the prefill is dropped entirely; the operator's text
# is never truncated or partially inserted.
WA_CLICK_TO_CHAT_MAX_URL_CHARS = 2000

# Chatwoot returns message_type either as its numeric enum or as a string.
_OUTGOING_MESSAGE_TYPES: frozenset[object] = frozenset({1, "outgoing"})
_INCOMING_MESSAGE_TYPES: frozenset[object] = frozenset({0, "incoming"})

# An attachment's `file_type`, in both shapes the Chatwoot API has used: the
# serializer's string and the raw enum ordinal. The ordinals are Chatwoot's own
# `Attachment` enum (image: 0, audio: 1, video: 2, file: 3, ...), so a video
# attachment and an audio one are told apart by a value Chatwoot assigns, never
# by the file name or the MIME type we happened to upload.
_AUDIO_ATTACHMENT_FILE_TYPES: frozenset[object] = frozenset({1, "audio"})
_VIDEO_ATTACHMENT_FILE_TYPES: frozenset[object] = frozenset({2, "video"})

# Bounds for the inbound-attachment reconciliation scan. Smaller than the mirror
# note budget on purpose: it answers "did MY last POST land?", and the message it
# looks for would be among the newest in the conversation — the first page — so a
# deeper walk could only cost latency under a held event lock.
_INBOUND_ATTACHMENT_MAX_PAGES = 3
_INBOUND_ATTACHMENT_TOTAL_DEADLINE_SEC = 5.0

# Chatwoot (4.17) serves a conversation's messages one page at a time and pages
# backwards through ``before=<message id>``. Its query filters ``id < before``,
# orders by ``created_at DESC``, takes a page, and then REVERSES it — so the array
# that comes back is in ASCENDING chronological order and ``page[0]`` is the
# oldest message on the page. It is NOT newest-first, and the numerically
# smallest id on the page is NOT necessarily its chronological boundary.
#
# A full page is this many messages; a shorter page therefore proves the walked
# history ended there.
_MIRROR_NOTE_PAGE_SIZE = 20

# Conservative page budget for one legacy marker scan, bounding it to
# ~_MIRROR_NOTE_PAGE_SIZE * _MIRROR_NOTE_MAX_PAGES ≈ 200 messages. The scan stops
# the moment it has proof, so a note on the first page costs exactly one request
# no matter how much older history exists; this budget only limits how far back a
# scan will look for a note it has not found yet. Exhausting it is a fail-closed
# miss. New mirror notes do not depend on this at all — they are resolved through
# the durable registry in ``chatwoot_mirror_registry`` in one indexed read.
_MIRROR_NOTE_MAX_PAGES = 10

# One wall-clock ceiling for the WHOLE scan, enforced as a real cancellation
# boundary (``asyncio.timeout``) and not merely as an HTTPX timeout argument.
#
# The difference matters: an HTTPX timeout bounds the pool/connect/write/read
# stages and network inactivity, so a transport that keeps dribbling bytes, or a
# coroutine that is slow between awaits, can outlive it. The scan runs inline
# while the WhatsAppEvent row is locked and events are processed serially, so the
# whole proof must be bounded in real time — ten independent 15s client timeouts
# would be 150 seconds of held lock for a best-effort cosmetic improvement.
_MIRROR_NOTE_TOTAL_DEADLINE_SEC = 5.0

# Per-page ceiling handed to HTTPX as an ADDITIONAL network guard, never as the
# absolute guarantee. The effective value is the smaller of this and the budget
# that remains, so a stalled page cannot eat the whole deadline on its own.
_MIRROR_NOTE_PAGE_TIMEOUT_SEC = 2.0


def _monotonic() -> float:
    """Monotonic clock for the scan deadline (patched in tests, never mocked in prod)."""
    return time.monotonic()


@dataclass(frozen=True)
class MirroredNote:
    """The Chatwoot message a private mirror note actually became.

    Returned by :meth:`ChatwootClient.mirror_outbound_as_note` so the caller can
    record a durable WAMID → Message.id link. ``None`` is returned instead
    whenever Chatwoot did not answer with a usable id, and then no link is
    recorded and the reaction path degrades to its visible quote.
    """

    conversation_id: int
    message_id: int


# Bound for a composed scope id, matching the registry column. A longer
# composition collapses to a deterministic digest rather than being truncated,
# because a truncated namespace could collide with a different installation.
CHATWOOT_SCOPE_ID_MAX_CHARS = 200

# Characters kept literal when composing a scope id. ``|`` is deliberately NOT
# safe: it is the field separator, so any ``|`` inside a part is percent-encoded
# and the composition stays injective (two different installations can never
# compose to the same string) while remaining readable for ops.
_SCOPE_PART_SAFE = ":/.-_~"


def _scope_part(value: str) -> str:
    return quote(value, safe=_SCOPE_PART_SAFE)


def build_chatwoot_scope_id(
    base_url: str | None,
    account_id: object,
    installation_generation: str | None,
) -> str | None:
    """Namespace that pins a Chatwoot id to one installation, account and generation.

    Chatwoot message and conversation ids only mean something inside one
    installation and one account. A fresh database behind the same URL restarts
    those ids, so a stored ``wamid -> Message.id`` mapping from the previous
    installation could match an unrelated new message. Every registry row is
    therefore namespaced by this value, and a lookup requires an exact match.

    Composed from three non-secret parts — the normalized base URL (the
    installation), the account id, and the operator's rotatable generation token.
    The API token is never part of it.

    Returns ``None`` when any part is missing or unusable. ``None`` means "no
    valid scope", and the caller must then treat the registry as unavailable:
    write nothing, read nothing, fall back. That is also the rollout switch —
    until the generation token is configured the registry stays inert.
    """
    generation = (installation_generation or "").strip()
    if not generation:
        return None

    installation = _chatwoot_installation_parts(base_url, account_id)
    if installation is None:
        return None

    return _capped_scope(f"{installation}|{_scope_part(generation)}")


def _chatwoot_installation_parts(base_url: str | None, account_id: object) -> str | None:
    """``<normalized installation>|<account id>``, raw and uncapped, or ``None``.

    Factored out of :func:`build_chatwoot_scope_id` without changing a single
    character of what that function composes, because the strings it has already
    written into ``chatwoot_outbound_mirrors`` have to keep comparing equal.
    """
    raw_url = (base_url or "").strip()
    if not raw_url:
        return None
    split = urlsplit(raw_url)
    if not split.scheme or not split.netloc:
        return None
    # Case-insensitive parts lowered, path kept (Chatwoot may be mounted under
    # one), query/fragment dropped — they are not part of an installation's
    # identity and would only add spurious differences.
    installation = f"{split.scheme.lower()}://{split.netloc.lower()}{split.path.rstrip('/')}"

    if isinstance(account_id, bool) or not isinstance(account_id, int) or account_id <= 0:
        return None

    return f"{_scope_part(installation)}|{account_id}"


def _capped_scope(scope: str) -> str:
    if len(scope) <= CHATWOOT_SCOPE_ID_MAX_CHARS:
        return scope
    # Still deterministic and still injective, just no longer readable. A
    # truncated namespace could collide with a different installation.
    return f"sha256:{hashlib.sha256(scope.encode('utf-8')).hexdigest()}"


def build_chatwoot_installation_id(base_url: str | None, account_id: object) -> str | None:
    """Namespace that pins a Chatwoot id to one installation and account.

    The same idea as :func:`build_chatwoot_scope_id` minus the operator's
    rotatable generation token, and that difference is deliberate.

    The generation exists so an operator can RETIRE long-lived mappings after
    the database behind the same URL is replaced, and until it is configured the
    mirror registry stays inert — which is the right default for a cosmetic
    reply preview that can always fall back to a visible quote.

    An inbound audio delivery claim cannot be inert. It is the record of
    "a POST was begun into this conversation", it lives for seconds or minutes,
    and without it a webhook redelivery would create a second recording in the
    operator's conversation. So it is namespaced by the installation and account
    alone — exactly the scope in which a Chatwoot conversation id means
    something — and it works on a deployment that has never set a generation.

    Returns ``None`` when the base URL or the account id is missing or unusable;
    the caller must then refuse to deliver rather than claim without a namespace.
    """
    installation = _chatwoot_installation_parts(base_url, account_id)
    if installation is None:
        return None
    return _capped_scope(installation)


def _wa_phone_digits(phone_e164: str | None) -> str | None:
    """Return the international number as bare digits, or None when unusable.

    wa.me accepts digits only: no ``+``, spaces, brackets or hyphens.
    """
    if not phone_e164:
        return None
    digits = re.sub(r"\D", "", phone_e164)
    return digits or None


def append_wa_deeplink(text: str, phone_e164: str | None) -> str:
    """Append a WhatsApp deeplink footer to a Chatwoot message body.

    Idempotent: skipped when the deeplink is already present or when
    phone_e164 contains no digits.
    """
    digits = _wa_phone_digits(phone_e164)
    if digits is None:
        return text
    wa_url = f"https://wa.me/{digits}"
    if wa_url in text:
        return text
    return f"{text}\n\n---\n\U0001f4ac Написать в WhatsApp: {wa_url}"


def build_wa_click_to_chat_url(phone_e164: str | None, text: str | None = None) -> str | None:
    """Build a wa.me Click-to-Chat URL, optionally prefilling the composer.

    ``https://wa.me/<digits>`` without ``text``, ``https://wa.me/<digits>?text=
    <percent-encoded>`` with it. Encoding uses ``quote(text, safe="")``, so
    spaces, newlines, ``&``, ``?``, ``#``, ``%``, quotes, brackets, Unicode and
    emoji all survive a round trip through ``unquote``.

    The length test is applied to the FINISHED ASCII URL after percent-encoding.
    Over :data:`WA_CLICK_TO_CHAT_MAX_URL_CHARS` the prefill is dropped and the
    plain wa.me URL is returned — the text is never truncated or partially
    inserted. An unusable phone returns ``None``.

    The link only opens WhatsApp and fills the composer. It sends nothing, and it
    does not bypass Meta's 24h customer service window: whatever the operator
    then sends comes from their own WhatsApp account.
    """
    digits = _wa_phone_digits(phone_e164)
    if digits is None:
        return None
    base_url = f"https://wa.me/{digits}"
    if not text:
        return base_url
    prefilled_url = f"{base_url}?text={quote(text, safe='')}"
    if len(prefilled_url) > WA_CLICK_TO_CHAT_MAX_URL_CHARS:
        return base_url
    return prefilled_url


def outbound_mirror_content_attributes(provider_message_id: str | None) -> dict[str, Any] | None:
    """Narrow technical ``content_attributes`` for an outbound mirror note.

    Exactly two keys — the versioned marker and the exact Meta wamid. No internal
    meta dict, no PII, no template/job/record fields are forwarded to Chatwoot.
    Returns ``None`` when there is no wamid to bind, so the note is posted
    unchanged and stays a plain historical note that can never be proven native.
    """
    wamid = (provider_message_id or "").strip()
    if not wamid:
        return None
    return {
        "altegio_bot_message_kind": OUTBOUND_MIRROR_MESSAGE_KIND,
        "whatsapp_provider_message_id": wamid,
    }


def _parse_conversation_messages(data: Any) -> list[Any] | None:
    """Normalize one page of the conversation messages endpoint.

    Returns the page as a list — possibly EMPTY, which is a legitimate final page
    and a valid proof that the walked history ended. Returns ``None`` only when
    the body is not a recognizable messages payload at all, so a malformed
    response can never be mistaken for "no more messages" and must fail closed.
    """
    if isinstance(data, list):
        return data
    if not isinstance(data, dict):
        return None
    payload = data.get("payload")
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        messages = payload.get("messages")
        if isinstance(messages, list):
            return messages
    return None


def _parse_returned_content_attributes(value: Any) -> dict[str, Any] | None:
    """Read ``content_attributes`` off an API response, or None when unusable.

    Accepts a JSON object and a JSON-object string (older Chatwoot versions
    serialize the column). Anything else is malformed for our purposes and must
    make the candidate fail closed instead of being guessed at.
    """
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return None
        return parsed if isinstance(parsed, dict) else None
    return None


def _positive_chatwoot_id(value: Any) -> int | None:
    """A usable Chatwoot id: a positive integer, and not a bool."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if value > 0 else None


def _message_id(message: Any) -> int | None:
    """The usable Chatwoot message id, or None.

    Usable means a positive integer — the same rule for a proven native target
    and for a pagination cursor, so the two can never drift apart.
    """
    if not isinstance(message, dict):
        return None
    return _positive_chatwoot_id(message.get("id"))


def _page_boundary_message_id(page: list[Any]) -> int | None:
    """The id of the page's CHRONOLOGICAL boundary — the next ``before`` cursor.

    Chatwoot returns the page in ascending chronological order, so the boundary is
    ``page[0]``: the oldest message on the page. This is deliberately positional
    and deliberately NOT ``min(id)``. The two coincide only while ids happen to
    increase with ``created_at``; a backdated or imported message breaks that, and
    a cursor taken from the numerically smallest id would then name a message that
    is not the boundary and skip real history between the two.

    The page is never re-sorted here — reordering the server's answer would throw
    away the only ordering information the response carries.

    ``None`` when the page is empty or its boundary message has no usable id, in
    which case the walk cannot be continued and must fail closed rather than
    re-request the same page or guess a different boundary.
    """
    if not page:
        return None
    return _message_id(page[0])


def _mirror_note_message_id(
    message: Any,
    *,
    conversation_id: int,
    provider_message_id: str,
) -> int | None:
    """Return the message id when this message is a PROVEN mirror note.

    Every condition must hold at once; a single missing proof returns ``None``.
    Nothing here looks at the body, the template code, recency or result order.
    """
    if not isinstance(message, dict):
        return None
    own_conversation_id = message.get("conversation_id")
    if own_conversation_id is not None and own_conversation_id != conversation_id:
        return None
    message_type = message.get("message_type")
    if isinstance(message_type, bool) or message_type not in _OUTGOING_MESSAGE_TYPES:
        return None
    if message.get("private") is not True:
        return None
    attributes = _parse_returned_content_attributes(message.get("content_attributes"))
    if attributes is None:
        return None
    if attributes.get("altegio_bot_message_kind") != OUTBOUND_MIRROR_MESSAGE_KIND:
        return None
    if attributes.get("whatsapp_provider_message_id") != provider_message_id:
        return None
    return _message_id(message)


class _IncomingMediaMatcher(Protocol):
    """The per-type test one reconciliation scan applies to every message."""

    def __call__(self, message: Any, *, conversation_id: int, source_id: str) -> int | None: ...


@dataclass(frozen=True)
class IncomingMediaLookup:
    """What one bounded reconciliation scan FOUND about an inbound wamid.

    ``message_id`` is the only load-bearing field. Set, the message exists in
    that conversation and the caller adopts its id. Unset, the caller has learnt
    nothing it may act on: it must NOT post, and it must not conclude that
    Chatwoot created nothing.

    That asymmetry is the contract, and it is why this lookup never decides
    whether a POST may happen — a durable delivery claim does. Two reasons:

    * a bounded walk of a long conversation runs out of pages, and an answer of
      "I could not reach far enough" must never block a first delivery;
    * an EMPTY answer moments after a timed-out POST is not evidence either.
      Chatwoot may have accepted the upload and still be committing it, so
      "I did not see it" and "it does not exist" are different statements and
      only the first one is ever true here.

    ``conclusive`` and ``reason`` are therefore diagnostics: ``conclusive``
    records that the walked history was read to its end, and ``reason`` names
    what stopped the walk. They go into logs and into the claim's stored reason
    so an operator can tell a long history from a broken page; neither is a
    licence to create a message.
    """

    message_id: int | None
    conclusive: bool
    reason: str


# The same answer shape for every inbound media type, kept under its original
# name as well. The scan differs between audio and video only in WHICH
# attachment `file_type` counts as a match, never in what an answer means.
IncomingAudioLookup = IncomingMediaLookup


# Transport failures that prove the attachment POST never left this process.
#
# `ConnectError` and `ConnectTimeout`: no connection to Chatwoot was ever
# established. `PoolTimeout`: no connection was even taken from the pool, so
# the request was not written anywhere. In all three the body cannot have
# reached Chatwoot, so the attempt is releasable and the next pass for the same
# wamid may deliver the recording.
#
# Deliberately NOT here: `ReadTimeout` and `ReadError` (the request was sent and
# the answer was lost), and `WriteTimeout` and `WriteError` (part of the body
# went out and how much Chatwoot kept is unknowable). `ConnectTimeout` is listed
# explicitly because it is a `TimeoutException`, not a `ConnectError`, so no
# single base class covers exactly this set.
_NEVER_SENT_ERRORS: tuple[type[Exception], ...] = (
    httpx.ConnectError,
    httpx.ConnectTimeout,
    httpx.PoolTimeout,
)


class ChatwootAttachmentError(RuntimeError):
    """A failed attachment POST, and what is actually known about it.

    Two independent questions, and the caller needs both:

    ``outcome_unknown`` is a statement about EVIDENCE rather than about
    severity. A proven refusal or a failure before sending lets the caller
    release the attempt. A 422, a 5xx, a lost reply or a success body without an
    id leaves the attempt open for reconciliation in its original conversation.

    ``final_refusal`` says the answer will not change. It is only ever set when
    nothing was created AND the refusal is a property of what was sent rather
    than of the moment — the receiving side read the whole upload and rejected
    this file. Without it such a refusal is indistinguishable from a rate limit,
    so the same bytes are fetched from Meta and uploaded again on every pass, to
    be refused identically every time. It is never set for an unknown outcome: a
    file that may already be in Chatwoot has not been refused at all.
    """

    def __init__(self, reason: str, *, outcome_unknown: bool, final_refusal: bool = False) -> None:
        self.reason = reason
        self.outcome_unknown = outcome_unknown
        self.final_refusal = final_refusal and not outcome_unknown
        super().__init__(reason)


# Refusals that are about the UPLOAD itself and will therefore be repeated
# verbatim for the same bytes. 413 is the one Chatwoot answers for a file past
# its own attachment ceiling, which this project's inbound limit does not
# decide: the receiving side's limit can be lower, and only it knows.
#
# Everything else a 4xx can mean is deliberately absent. 401, 403 and 404 look
# permanent and are not — a token, a scope or a conversation that is wrong today
# can be right after a fix, and writing those down as final would drop the
# customer's file because of a misconfiguration. 429 is the explicit opposite.
_FINAL_ATTACHMENT_REFUSAL_STATUSES: frozenset[int] = frozenset({413})


def _attachment_refusal_is_final(res: Any) -> bool:
    """Whether this refusal is about the file rather than about the moment.

    ``Retry-After`` overrides the status, because a server that names a time to
    come back has said in so many words that the answer is temporary — which
    HTTP allows even for 413. Its value is not parsed and not acted on: the
    retry schedule here is the recovery pass's own, and all that is read from
    the header is that the server sent one.
    """
    try:
        status = int(res.status_code)
    except (TypeError, ValueError):  # pragma: no cover - httpx always has an int
        return False
    if status not in _FINAL_ATTACHMENT_REFUSAL_STATUSES:
        return False
    headers = getattr(res, "headers", None)
    retry_after = headers.get("retry-after") if hasattr(headers, "get") else None
    return not (isinstance(retry_after, str) and retry_after.strip())


def _attachments_of(message: Any) -> list[Any]:
    if not isinstance(message, dict):
        return []
    attachments = message.get("attachments")
    return attachments if isinstance(attachments, list) else []


def _has_attachment_of_type(message: Any, file_types: frozenset[object]) -> bool:
    """Whether *message* carries at least one attachment of one of *file_types*."""
    return any(
        isinstance(attachment, dict) and attachment.get("file_type") in file_types
        for attachment in _attachments_of(message)
    )


def _has_audio_attachment(message: Any) -> bool:
    """Whether *message* carries at least one audio attachment."""
    return _has_attachment_of_type(message, _AUDIO_ATTACHMENT_FILE_TYPES)


def _has_video_attachment(message: Any) -> bool:
    """Whether *message* carries at least one video attachment."""
    return _has_attachment_of_type(message, _VIDEO_ATTACHMENT_FILE_TYPES)


def _incoming_media_message_id(
    message: Any,
    *,
    conversation_id: int,
    source_id: str,
    has_attachment: Callable[[Any], bool],
) -> int | None:
    """The id of *message* when it is OUR inbound media of this type, else ``None``.

    Every condition has to hold at once, and none of them is a heuristic:

    * the message's own ``conversation_id`` does not contradict the destination
      — the page was already fetched BY that conversation, so this is
      defense-in-depth, and an absent field (older serializers omit it) is
      treated the same way the mirror-note matcher treats it: it disproves
      nothing, while a DIFFERENT value disqualifies the candidate outright;
    * ``message_type`` is incoming — an outgoing message or a private note is
      not the customer's audio. ``False`` is excluded explicitly, because it is
      an ``int`` in Python and would otherwise compare equal to the incoming
      enum value ``0``;
    * ``source_id`` equals the Meta wamid EXACTLY. ``source_id`` is what makes
      the match possible, but on an API inbox it is not enforced to be unique,
      which is why it is one condition here rather than the whole test;
    * the message actually carries an attachment of the EXPECTED type, so a
      text message that happens to share the ``source_id`` is not mistaken for
      the file — and neither is an attachment of the other media type. The type
      is part of the test rather than a detail, because the reconciliation's
      whole job is to say whether THIS delivery landed: a video attempt that
      found an audio message under the same ``source_id`` has not been proven,
      and adopting that id would leave the video undelivered and unnoticed;
    * the id is a positive integer, because an unusable id is not an answer.

    Nothing is matched by body text, position, ``created_at`` or time proximity.
    """
    if not isinstance(message, dict):
        return None
    own_conversation_id = message.get("conversation_id")
    if own_conversation_id is not None and own_conversation_id != conversation_id:
        return None
    message_type = message.get("message_type")
    if isinstance(message_type, bool) or message_type not in _INCOMING_MESSAGE_TYPES:
        return None
    if not isinstance(message.get("source_id"), str) or message.get("source_id") != source_id:
        return None
    if not has_attachment(message):
        return None
    return _message_id(message)


def _incoming_audio_message_id(
    message: Any,
    *,
    conversation_id: int,
    source_id: str,
) -> int | None:
    """:func:`_incoming_media_message_id` for an inbound AUDIO attachment.

    The predicate is resolved from the module at call time, so each media
    type's attachment test stays one named, independently checkable function
    rather than a set captured inside a shared matcher.
    """
    return _incoming_media_message_id(
        message,
        conversation_id=conversation_id,
        source_id=source_id,
        has_attachment=_has_audio_attachment,
    )


def _incoming_video_message_id(
    message: Any,
    *,
    conversation_id: int,
    source_id: str,
) -> int | None:
    """:func:`_incoming_media_message_id` for an inbound VIDEO attachment."""
    return _incoming_media_message_id(
        message,
        conversation_id=conversation_id,
        source_id=source_id,
        has_attachment=_has_video_attachment,
    )


def _log_and_raise(res: httpx.Response, ctx: str) -> None:
    """Log response body on error, then raise via raise_for_status."""
    if res.is_error:
        logger.warning(
            "chatwoot: %s failed status=%s body=%.300s",
            ctx,
            res.status_code,
            res.text,
        )
        res.raise_for_status()


def _note_route_response(res: httpx.Response, operation: str, *, statuses: tuple[int, ...]) -> Any:
    """Read a voucher note routing response without disclosing its payload or URL."""
    if res.status_code not in statuses:
        logger.warning("chatwoot: voucher note %s failed status=%s", operation, res.status_code)
        raise RuntimeError(f"Chatwoot voucher note {operation} failed")
    try:
        return res.json()
    except ValueError:
        raise ValueError(f"Chatwoot voucher note {operation} returned malformed JSON") from None


def _normalize_content_attributes(content_attributes: Any) -> dict[str, Any]:
    """Return content_attributes as a JSON object (dict) for the Chatwoot API body.

    Python-side normalization only — the Chatwoot REST API receives a real JSON
    object, never a JSON *string*. ``altegio_bot`` never touches Chatwoot's own
    database storage of ``content_attributes``.

    - str  → ``json.loads``; a valid JSON object returns a dict, anything else
      (invalid JSON, or valid JSON that is not an object) raises ValueError.
    - Mapping → a plain ``dict`` copy.
    - otherwise → TypeError.
    """
    if isinstance(content_attributes, str):
        try:
            parsed = json.loads(content_attributes)
        except json.JSONDecodeError as exc:
            raise ValueError("content_attributes_json_string_invalid") from exc
        if not isinstance(parsed, dict):
            raise ValueError("content_attributes_must_be_json_object")
        return parsed

    if isinstance(content_attributes, Mapping):
        return dict(content_attributes)

    raise TypeError("content_attributes_must_be_mapping")


class ChatwootClient:
    """Async Chatwoot API client with opt-in verified routing for voucher notes."""

    def __init__(
        self,
        *,
        base_url: str | None = None,
        api_token: str | None = None,
        account_id: int | None = None,
        inbox_id: int | None = None,
        timeout_sec: float = 15.0,
        forwarded_proto: str | None = None,
        installation_generation: str | None = None,
        strict_note_routing: bool = False,
    ) -> None:
        self._base_url = (base_url or settings.chatwoot_base_url).rstrip("/")
        self._api_token = api_token or settings.chatwoot_api_token
        self._account_id = account_id if account_id is not None else settings.chatwoot_account_id
        self._inbox_id = inbox_id if inbox_id is not None else settings.chatwoot_inbox_id
        self._strict_note_routing = strict_note_routing
        # Normalize once: an invalid value warns a single time per client,
        # not on every request.
        self._forwarded_proto = normalize_forwarded_proto(
            forwarded_proto if forwarded_proto is not None else settings.chatwoot_api_forwarded_proto
        )
        # Composed ONCE, here, from this client's own base_url/account. Both the
        # writer (the provider that posts the mirror note) and the reader (the
        # worker that answers the reaction) take it from the client object they
        # actually talk to, so the two sides can never normalize it differently.
        self._scope_id = build_chatwoot_scope_id(
            self._base_url,
            self._account_id,
            installation_generation
            if installation_generation is not None
            else settings.chatwoot_installation_generation,
        )
        # Installation + account only, with no generation token in it, so an
        # inbound audio delivery claim has a namespace even on a deployment that
        # has never set one. Composed here for the same reason the scope is:
        # both sides must read it off the client that actually talks to Chatwoot.
        self._installation_id = build_chatwoot_installation_id(self._base_url, self._account_id)
        # Before the client exists, so the FIRST request it makes is already
        # covered. Resolving the contact for an inbound message is
        # `GET /contacts/search?q=<phone>`, and HTTPX logs that URL at INFO —
        # the number itself, in a line the deployment archives.
        ensure_request_log_redaction()
        self._client = httpx.AsyncClient(timeout=timeout_sec)

    @property
    def scope_id(self) -> str | None:
        """Installation/account/generation namespace of this client, or None.

        ``None`` means no valid scope is configured, and the durable mirror
        registry must then be treated as unavailable in both directions.
        """
        return self._scope_id

    @property
    def installation_id(self) -> str | None:
        """Installation/account namespace of this client, or None.

        See :func:`build_chatwoot_installation_id` for why the inbound audio
        delivery claim uses this rather than :attr:`scope_id`.
        """
        return self._installation_id

    @property
    def inbox_id(self) -> int | None:
        """The inbox this client posts into, as it was resolved at construction.

        Recorded on a delivery claim so a recovery pass can rebuild a client
        pointing at the same inbox instead of guessing today's configuration.
        """
        return self._inbox_id

    async def aclose(self) -> None:
        await self._client.aclose()

    def _headers(self) -> dict[str, str]:
        headers = {
            "api_access_token": self._api_token,
            "Content-Type": "application/json",
        }
        if self._forwarded_proto:
            headers["X-Forwarded-Proto"] = self._forwarded_proto
        return headers

    def _api(self, path: str) -> str:
        return f"{self._base_url}/api/v1/accounts/{self._account_id}{path}"

    async def get_or_create_contact(
        self,
        phone_e164: str,
        *,
        name: str | None = None,
    ) -> int:
        """Return Chatwoot contact ID, creating one if necessary."""
        # Try to find existing contact by phone
        search_url = self._api("/contacts/search")
        res = await self._client.get(
            search_url,
            headers=self._headers(),
            params={"q": phone_e164, "include_contacts": "true"},
        )
        if self._strict_note_routing:
            contact_id = self._verified_note_contact(res, phone_e164)
            if contact_id is not None:
                return contact_id
        elif res.status_code == 200:
            data: dict[str, Any] = res.json()
            payload_list = data.get("payload") or []
            if isinstance(payload_list, list):
                for contact in payload_list:
                    if isinstance(contact, dict):
                        phone = (contact.get("phone_number") or "").strip()
                        if phone == phone_e164:
                            cid = contact.get("id")
                            if cid is not None:
                                current_name = contact.get("name")
                                if name and current_name != name:
                                    update_url = self._api(f"/contacts/{cid}")
                                    # Отправляем PUT-запрос на обновление.
                                    await self._client.put(update_url, headers=self._headers(), json={"name": name})
                                return int(cid)

        # Create new contact
        create_url = self._api("/contacts")
        body: dict[str, Any] = {"phone_number": phone_e164}
        if name:
            body["name"] = name
        res = await self._client.post(
            create_url,
            headers=self._headers(),
            json=body,
        )
        if self._strict_note_routing:
            data = _note_route_response(res, "create_contact", statuses=(200, 201))
            if isinstance(data, dict) and isinstance(data.get("payload"), dict):
                data = data["payload"].get("contact")
            contact_id = _positive_chatwoot_id(data.get("id")) if isinstance(data, dict) else None
            if contact_id is None or data.get("phone_number") != phone_e164:
                raise ValueError("Chatwoot voucher note contact creation was unconfirmed")
            return contact_id
        _log_and_raise(res, "create_contact")
        data = res.json()
        contact_id = data.get("id") or (data.get("payload") or {}).get("contact", {}).get("id")
        if contact_id is None:
            raise RuntimeError(f"Failed to create Chatwoot contact: {data}")
        return int(contact_id)

    @staticmethod
    def _verified_note_contact(res: httpx.Response, phone_e164: str) -> int | None:
        data = _note_route_response(res, "search_contact", statuses=(200,))
        payload = data.get("payload") if isinstance(data, dict) else None
        if not isinstance(payload, list):
            raise ValueError("Chatwoot voucher note contact search returned no usable list")
        # What the answer says about itself, before anything is concluded from
        # it. A stated incompleteness or a stated later page is a problem
        # whatever was found: either says there are matches this client has not
        # seen, and picking one of two cards for the same customer puts the note
        # in a thread nobody reads.
        meta = data.get("meta") if isinstance(data, dict) else None
        if meta is not None and not isinstance(meta, dict):
            raise ValueError("Chatwoot voucher note contact search returned malformed metadata")
        complete = False
        if isinstance(meta, dict):
            first_page = str(meta.get("current_page")).strip() == "1"
            if "current_page" in meta and not first_page:
                raise ValueError("Chatwoot voucher note contact search answered for a later page")
            if "has_more" in meta and meta["has_more"] is not False:
                raise ValueError("Chatwoot voucher note contact search was incomplete")
            # Chatwoot's count is the size of this page. Absence requires
            # explicit proof of both the first page and the end of the search.
            complete = first_page and meta.get("has_more") is False
            for key in ("count", "total_count"):
                if key not in meta:
                    continue
                value = meta[key]
                if type(value) is not int or value != len(payload):
                    raise ValueError("Chatwoot voucher note contact search returned an inconsistent count")
        matches = []
        for contact in payload:
            if not isinstance(contact, dict) or "phone_number" not in contact:
                raise ValueError("Chatwoot voucher note contact search returned a malformed contact")
            contact_id = _positive_chatwoot_id(contact.get("id"))
            if contact_id is None:
                raise ValueError("Chatwoot voucher note contact search returned a malformed contact")
            phone = contact["phone_number"]
            if phone is not None and not isinstance(phone, str):
                raise ValueError("Chatwoot voucher note contact search returned a malformed phone")
            if isinstance(phone, str) and phone.strip() == phone_e164:
                matches.append(contact_id)
        if len(matches) > 1:
            raise ValueError("Chatwoot voucher note contact search was ambiguous")
        if matches:
            return matches[0]
        # No match on this page. CREATING one is only safe once the search has
        # proven it found everything there is, on the first page — and an answer
        # with no metadata at all proves nothing. Absence of a statement is not
        # a statement of absence, and treating it as one creates a second
        # contact card for a customer who already has one.
        if not complete:
            raise ValueError("Chatwoot voucher note contact search completeness was unproven")
        return None

    async def get_or_create_conversation(self, contact_id: int) -> int:
        """Return a single persistent conversation for this contact.

        Strategy (WhatsApp-style single thread):
        1. Fetch all conversations for the contact in our inbox.
        2. Prefer an already-open one — return it immediately.
        3. If only resolved/pending ones exist — reopen the most recent one
           via POST /conversations/{id}/toggle_status instead of creating
           a new conversation. This keeps the full history in one thread.
        4. Only create a brand-new conversation when none exist at all.
        """
        list_url = self._api(f"/contacts/{contact_id}/conversations")
        res = await self._client.get(list_url, headers=self._headers())
        if self._strict_note_routing:
            conversations = self._verified_note_conversations(res, contact_id)
            open_conversations = [
                conv["id"] for conv in conversations if conv["inbox_id"] == self._inbox_id and conv["status"] == "open"
            ]
            if len(open_conversations) > 1:
                raise ValueError("Chatwoot voucher note conversation discovery was ambiguous")
            if open_conversations:
                return open_conversations[0]
        elif res.status_code == 200:
            data = res.json()
            conversations = data.get("payload") or [] if isinstance(data, dict) else (data or [])
        else:
            conversations = []

        best_conv_id: int | None = None  # самый свежий resolved/pending
        best_conv_created: int = -1  # unix timestamp для сравнения
        best_conv_tied = False

        if isinstance(conversations, list):
            for conv in conversations:
                if not isinstance(conv, dict):
                    continue

                if conv.get("inbox_id") != self._inbox_id:
                    continue

                cid = conv.get("id")
                if cid is None:
                    continue

                status = conv.get("status", "")
                if status == "open":
                    logger.debug(
                        "Chatwoot: reusing open conversation_id=%s for contact_id=%s",
                        cid,
                        contact_id,
                    )
                    return int(cid)

                if self._strict_note_routing and conv.get("created_at") in (None, ""):
                    # "The most recent closed thread" is only a choice if there
                    # is a time to compare. An ABSENT time used to read as zero,
                    # which made an undated conversation the newest one whenever
                    # it was the only candidate — a reopen decided by a field
                    # Chatwoot never sent.
                    raise ValueError("Chatwoot voucher note conversation timestamp was missing")
                created_at = conv.get("created_at") or 0
                if isinstance(created_at, str):
                    try:
                        from datetime import datetime as _dt

                        created_at = int(_dt.fromisoformat(created_at.replace("Z", "+00:00")).timestamp())
                    except Exception:
                        if self._strict_note_routing:
                            raise ValueError("Chatwoot voucher note conversation timestamp was malformed") from None
                        created_at = 0

                if self._strict_note_routing and (type(created_at) is not int or created_at <= 0):
                    raise ValueError("Chatwoot voucher note conversation timestamp was malformed")
                if int(created_at) > best_conv_created:
                    best_conv_created = int(created_at)
                    best_conv_id = int(cid)
                    best_conv_tied = False
                elif int(created_at) == best_conv_created:
                    best_conv_tied = True

        if self._strict_note_routing and best_conv_tied:
            raise ValueError("Chatwoot voucher note conversation discovery was ambiguous")

        # ── Шаг 3: реоткрываем самую свежую resolved/pending беседу ────
        if best_conv_id is not None:
            reopen_url = self._api(f"/conversations/{best_conv_id}/toggle_status")
            patch_res = await self._client.post(
                reopen_url,
                headers=self._headers(),
                json={"status": "open"},
            )
            if self._strict_note_routing:
                self._verify_note_conversation_reopened(patch_res, best_conv_id)
                return best_conv_id
            if patch_res.status_code in (200, 201):
                logger.info(
                    "Chatwoot: reopened conversation_id=%s for contact_id=%s (WhatsApp-style single thread)",
                    best_conv_id,
                    contact_id,
                )
                return best_conv_id

            # Если реоткрытие не удалось — логируем и падаем в создание новой
            logger.warning(
                "Chatwoot: failed to reopen conversation_id=%s (status=%s), will create new",
                best_conv_id,
                patch_res.status_code,
            )

        # ── Шаг 4: создаём новую беседу (только если нет ни одной) ─────
        create_url = self._api("/conversations")
        create_res = await self._client.post(
            create_url,
            headers=self._headers(),
            json={
                "inbox_id": self._inbox_id,
                "contact_id": contact_id,
                "status": "open",
            },
        )
        if self._strict_note_routing:
            data = _note_route_response(create_res, "create_conversation", statuses=(200, 201))
            conv_id = _positive_chatwoot_id(data.get("id")) if isinstance(data, dict) else None
            if (
                conv_id is None
                or _positive_chatwoot_id(data.get("inbox_id")) != self._inbox_id
                or data.get("status") != "open"
            ):
                raise ValueError("Chatwoot voucher note conversation creation was unconfirmed")
            if self._note_conversation_owner(data) != contact_id:
                raise ValueError("Chatwoot voucher note conversation belongs to another contact")
            return conv_id
        _log_and_raise(create_res, "create_conversation")
        data = create_res.json()
        conv_id = data.get("id")
        if conv_id is None:
            raise RuntimeError(f"Failed to create Chatwoot conversation: {data}")
        logger.info(
            "Chatwoot: created new conversation_id=%s for contact_id=%s",
            conv_id,
            contact_id,
        )
        return int(conv_id)

    @staticmethod
    def _note_conversation_owner(conv: dict[str, Any]) -> int:
        """Require one proven contact ID across the response's owner fields."""
        stated: list[Any] = []
        if "contact_id" in conv:
            stated.append(conv["contact_id"])
        meta = conv.get("meta")
        if isinstance(meta, dict):
            sender = meta.get("sender")
            if isinstance(sender, dict) and "id" in sender:
                stated.append(sender["id"])
            elif "sender" in meta:
                # A sender that is present and is not an object says something
                # about the owner that cannot be read.
                raise ValueError("Chatwoot voucher note conversation owner was malformed")
        elif "meta" in conv and meta is not None:
            raise ValueError("Chatwoot voucher note conversation owner was malformed")
        owners = set()
        for value in stated:
            owner = _positive_chatwoot_id(value)
            if owner is None:
                raise ValueError("Chatwoot voucher note conversation owner was malformed")
            owners.add(owner)
        if not owners:
            raise ValueError("Chatwoot voucher note conversation owner was missing")
        if len(owners) > 1:
            # The payload contradicts itself about whose thread this is.
            raise ValueError("Chatwoot voucher note conversation owner was contradictory")
        return owners.pop()

    @staticmethod
    def _verified_note_conversations(res: httpx.Response, contact_id: int) -> list[dict[str, Any]]:
        data = _note_route_response(res, "list_conversations", statuses=(200,))
        conversations = data.get("payload") if isinstance(data, dict) else data
        if not isinstance(conversations, list):
            raise ValueError("Chatwoot voucher note conversation discovery returned no usable list")
        # Chatwoot returns at most 20 conversations for the contact. A full
        # response does not prove the end of the list or the preferred thread.
        if len(conversations) >= 20:
            raise ValueError("Chatwoot voucher note conversation discovery was incomplete")
        seen_ids: set[int] = set()
        for conv in conversations:
            conv_id = _positive_chatwoot_id(conv.get("id")) if isinstance(conv, dict) else None
            if (
                conv_id is None
                or conv_id in seen_ids
                or _positive_chatwoot_id(conv.get("inbox_id")) is None
                or conv.get("status") not in ("open", "resolved", "pending", "snoozed")
            ):
                raise ValueError("Chatwoot voucher note conversation discovery returned a malformed conversation")
            if ChatwootClient._note_conversation_owner(conv) != contact_id:
                raise ValueError("Chatwoot voucher note conversation belongs to another contact")
            seen_ids.add(conv_id)
        return conversations

    @staticmethod
    def _verify_note_conversation_reopened(res: httpx.Response, conversation_id: int) -> None:
        data = _note_route_response(res, "reopen_conversation", statuses=(200, 201))
        payload = data.get("payload") if isinstance(data, dict) else None
        if (
            not isinstance(payload, dict)
            or payload.get("success") is not True
            or _positive_chatwoot_id(payload.get("conversation_id")) != conversation_id
            or payload.get("current_status") != "open"
        ):
            raise ValueError("Chatwoot voucher note conversation reopen was unconfirmed")

    async def send_message(
        self,
        conversation_id: int,
        content: str,
        *,
        message_type: str = "outgoing",
        private: bool = False,
        content_attributes: dict[str, Any] | None = None,
        log_response_body: bool = True,
    ) -> int:
        """Post a message to a conversation. Returns the message ID.

        ``content_attributes`` is normalized to a JSON object (dict) before the
        API POST and forwarded to Chatwoot when provided (used for native reply
        rendering via ``in_reply_to`` / ``in_reply_to_external_id``).  It is
        omitted entirely when ``None`` so existing behavior is unchanged.

        ``altegio_bot`` only sends ``content_attributes`` through the Chatwoot
        REST API; it never connects to Chatwoot's database and never rewrites how
        Chatwoot stores ``content_attributes`` afterwards. Success is the created
        message id from the API response — not any particular DB storage shape.
        """
        url = self._api(f"/conversations/{conversation_id}/messages")

        # Формируем тело без поля private
        body: dict[str, Any] = {
            "content": content,
            "message_type": message_type,
        }

        normalized_attributes: dict[str, Any] | None = None
        if content_attributes is not None:
            normalized_attributes = _normalize_content_attributes(content_attributes)
            body["content_attributes"] = normalized_attributes

        # Chatwoot выдает 422, если отправить поле private для входящих сообщений,
        # поэтому добавляем его ТОЛЬКО для исходящих/заметок.
        if message_type == "outgoing":
            body["private"] = private

        res = await self._client.post(url, headers=self._headers(), json=body)
        if log_response_body:
            _log_and_raise(res, "send_message")
        else:
            # A note API response can echo its body and other contact details.
            res.raise_for_status()
        data: dict[str, Any] = res.json()
        msg_id = data.get("id")
        if not log_response_body:
            message_id = _positive_chatwoot_id(msg_id)
            if message_id is None:
                raise RuntimeError("Chatwoot send_message returned no valid id")
            return message_id
        if msg_id is None:
            raise RuntimeError(f"Chatwoot send_message returned no id: {data}")
        message_id = int(msg_id)

        # content_attributes are sent through the Chatwoot REST API only. We do
        # NOT touch Chatwoot's DB afterwards: the current Chatwoot version expects
        # its own serialized storage format, and rewriting it can break Chatwoot
        # UI/API rendering. The created message id is the success criterion.
        return message_id

    async def _conversation_has_inbound(self, conversation_id: int) -> bool:
        """Return True if the conversation has any incoming message from client.

        Used to decide whether to attach a wa.me deeplink to mirror notes:
        deeplink is only useful when the client has never written themselves,
        so a master can initiate contact via personal WhatsApp.  Once the
        client has written in, the deeplink is noise.

        Returns False on any API error so deeplink is kept as the safe default.
        """
        url = self._api(f"/conversations/{conversation_id}/messages")
        try:
            res = await self._client.get(url, headers=self._headers())
            if res.status_code != 200:
                return False
            data = res.json()
            messages: list = []
            if isinstance(data, list):
                messages = data
            elif isinstance(data, dict):
                payload = data.get("payload", [])
                if isinstance(payload, list):
                    messages = payload
                elif isinstance(payload, dict):
                    messages = payload.get("messages", [])
            return any(m.get("message_type") in (0, "incoming") for m in messages if isinstance(m, dict))
        except Exception:
            return False

    async def get_or_create_incoming_conversation(
        self,
        phone_e164: str,
        *,
        contact_name: str | None = None,
    ) -> int:
        """Resolve the conversation an inbound message would land in.

        Returns the conversation id WITHOUT posting a message, so the caller
        can decide whether a native ``in_reply_to`` target lives in this same
        conversation before sending.  Mirrors the contact/conversation
        resolution that :meth:`log_incoming_message` performs.
        """
        contact_id = await self.get_or_create_contact(
            phone_e164,
            name=contact_name,
        )
        return await self.get_or_create_conversation(contact_id)

    async def log_incoming_message(
        self,
        phone_e164: str,
        content: str,
        *,
        contact_name: str | None = None,
        content_attributes: dict[str, Any] | None = None,
    ) -> tuple[int, int]:
        """Log an incoming message from a customer.

        Returns (conversation_id, chatwoot_message_id).
        Best-effort: callers should catch all exceptions.

        ``content_attributes`` (when provided) is forwarded so a WhatsApp
        reply can render as a native Chatwoot reply (``in_reply_to``).

        No wa.me deeplink is appended — the client already has WhatsApp open
        and the link would only add noise to the conversation view.
        """
        conversation_id = await self.get_or_create_incoming_conversation(
            phone_e164,
            contact_name=contact_name,
        )

        message_id = await self.send_message(
            conversation_id,
            content,
            message_type="incoming",
            content_attributes=content_attributes,
        )
        # DEBUG, not INFO: normal per-message path, fires for every inbound
        # WhatsApp message (incl. native reply/reaction) — must not add noise.
        logger.debug(
            "chatwoot: incoming logged phone=%s conversation_id=%s message_id=%s",
            phone_e164,
            conversation_id,
            message_id,
        )
        return conversation_id, message_id

    async def _conversation_messages_page(
        self,
        conversation_id: int,
        *,
        before: int | None,
        timeout: float,
        scan_label: str = "mirror note",
    ) -> list[Any] | None:
        """One page of a conversation's messages, or None when unusable.

        ``None`` is the single fail-closed signal covering a transport error, any
        status other than 200, a body that is not JSON, and a body that is not a
        recognizable messages payload. An empty list is a real, usable page.

        ``timeout`` is the remaining share of the scan's overall wall-clock
        deadline, so no single page can outlive the whole budget.

        Logs carry only the conversation id, the cursor presence and a stable
        reason — never a wamid, phone, message body, URL, token or response body.
        """
        url = self._api(f"/conversations/{conversation_id}/messages")
        params = {"before": str(before)} if before is not None else None
        try:
            res = await self._client.get(url, headers=self._headers(), params=params, timeout=timeout)
        except Exception as exc:
            logger.debug(
                "chatwoot: %s page conversation_id=%s paged=%s reason=transport_error error_type=%s",
                scan_label,
                conversation_id,
                before is not None,
                type(exc).__name__,
            )
            return None
        if res.status_code != 200:
            logger.debug(
                "chatwoot: %s page conversation_id=%s paged=%s reason=http_status status=%s",
                scan_label,
                conversation_id,
                before is not None,
                res.status_code,
            )
            return None
        try:
            data = res.json()
        except ValueError:
            logger.debug(
                "chatwoot: %s page conversation_id=%s paged=%s reason=malformed_json",
                scan_label,
                conversation_id,
                before is not None,
            )
            return None
        messages = _parse_conversation_messages(data)
        if messages is None:
            logger.debug(
                "chatwoot: %s page conversation_id=%s paged=%s reason=malformed_payload",
                scan_label,
                conversation_id,
                before is not None,
            )
        return messages

    async def find_outbound_mirror_note(
        self,
        conversation_id: int,
        provider_message_id: str,
    ) -> int | None:
        """Legacy bounded scan for the private mirror note of one outbound wamid.

        This is the FALLBACK path, for notes posted before the durable registry in
        ``chatwoot_mirror_registry`` existed. New notes are resolved from that
        registry in one indexed read and never reach this method.

        Trust model
        -----------
        The exact versioned marker carrying the exact wamid is accepted as
        sufficient proof, and the scan stops at the page that proves it. A
        candidate counts only when ALL of these hold at once:

        - it is listed by THIS conversation's messages endpoint, and its own
          ``conversation_id`` (when the payload carries one) is this conversation;
        - ``message_type`` is outgoing;
        - ``private`` is exactly ``True``;
        - ``content_attributes.altegio_bot_message_kind`` equals the expected
          marker version :data:`OUTBOUND_MIRROR_MESSAGE_KIND`;
        - ``content_attributes.whatsapp_provider_message_id`` equals the wamid
          exactly;
        - ``id`` is a positive integer.

        Nothing is ever matched by body, template code, ``created_at``, time
        proximity or "the last message", and a page is never re-sorted.

        Uniqueness is checked over the pages actually walked, which is the region
        this trust model is responsible for: two distinct proven ids seen before
        the scan stops are refused. Uniqueness is NOT claimed globally — the scan
        stops at its proof, so a duplicate marker further back is not looked for.
        Global uniqueness for new notes comes from the registry's unique key on the
        wamid instead.

        Cost and bounds
        ---------------
        A note on the first page costs exactly one request, regardless of how much
        older history the conversation has. Network cost scales with the distance
        to the target, not with the length of the conversation.

        Two bounds. :data:`_MIRROR_NOTE_MAX_PAGES` caps how many pages may be read.
        :data:`_MIRROR_NOTE_TOTAL_DEADLINE_SEC` caps the real time of the whole
        walk and is enforced as an actual cancellation boundary via
        ``asyncio.timeout``, not merely as an HTTPX timeout argument: an HTTPX
        timeout bounds connect/write/read stages and network inactivity, so a
        trickling transport can outlive it. The same absolute deadline is also
        re-checked before every request and again after every await — before a page
        is parsed and before a found id is returned — so a response that arrived
        late is never accepted. :data:`_MIRROR_NOTE_PAGE_TIMEOUT_SEC` remains an
        additional per-page network guard, never the guarantee.

        An external cancellation (worker shutdown) propagates as
        ``asyncio.CancelledError``; it is never reported as an ordinary miss.

        Pagination
        ----------
        Chatwoot returns each page in ascending chronological order, so the next
        cursor is the id of ``page[0]`` — the chronological boundary — and never
        ``min(id)``. The cursor must strictly decrease.

        Known upstream limitation: Chatwoot filters the next page by ``id <
        before`` while ordering by ``created_at``. When ids are not monotonic with
        ``created_at`` (backdated or imported messages) no id cursor can express
        that ordering, so this scan may not reach such a message. That defect is
        not papered over here; it is the reason new notes use the durable registry.

        Fail-closed
        -----------
        ``None`` — keep the caller's visible-quote fallback — for no match, for two
        distinct matches inside the walked region, for an HTTP/transport error, a
        malformed JSON body or an unrecognizable payload on any page, for a page
        whose boundary yields no usable cursor, for a cursor that would not
        strictly decrease (a replayed page), for the page budget running out, and
        for the wall-clock deadline expiring — whether it expired between requests,
        during one, or before a late answer could be read.

        Read-only through the REST API; Chatwoot's database is never touched.
        """
        wamid = (provider_message_id or "").strip()
        if not conversation_id or not wamid:
            return None

        budget = _MIRROR_NOTE_TOTAL_DEADLINE_SEC
        deadline = _monotonic() + budget
        try:
            # The real boundary. ``asyncio.timeout`` cancels whatever the scan is
            # awaiting when the budget runs out, so a hung or trickling transport
            # cannot outlive it the way a bare HTTPX timeout argument can. An
            # EXTERNAL cancellation (worker shutdown) is re-raised as
            # CancelledError by this context manager rather than converted, and
            # CancelledError is a BaseException, so nothing below swallows it.
            async with asyncio.timeout(budget):
                return await self._scan_for_outbound_mirror_note(
                    conversation_id,
                    wamid,
                    deadline=deadline,
                )
        except TimeoutError:
            logger.debug(
                "chatwoot: mirror note not proven conversation_id=%s reason=deadline_cancelled",
                conversation_id,
            )
            return None

    async def _scan_for_outbound_mirror_note(
        self,
        conversation_id: int,
        wamid: str,
        *,
        deadline: float,
    ) -> int | None:
        """Walk the conversation for the marker. See :meth:`find_outbound_mirror_note`.

        ``deadline`` is one absolute monotonic instant for the whole walk. It is
        re-checked before every request AND after every await — before the page is
        parsed and before a found message id is returned — so a response that only
        arrived after the budget expired is never accepted as a native target.
        """
        matches: set[int] = set()
        cursor: int | None = None
        pages = 0
        scanned = 0

        while True:
            remaining = deadline - _monotonic()
            if remaining <= 0:
                logger.debug(
                    "chatwoot: mirror note not proven conversation_id=%s reason=deadline_exceeded pages=%s messages=%s",
                    conversation_id,
                    pages,
                    scanned,
                )
                return None

            page = await self._conversation_messages_page(
                conversation_id,
                before=cursor,
                timeout=min(_MIRROR_NOTE_PAGE_TIMEOUT_SEC, remaining),
            )

            # Re-checked AFTER the await and BEFORE the page is parsed: the HTTPX
            # timeout bounds network stages, not the real time this coroutine
            # spent, so a late answer must not become evidence.
            if deadline - _monotonic() <= 0:
                logger.debug(
                    "chatwoot: mirror note not proven conversation_id=%s reason=deadline_exceeded_after_response "
                    "pages=%s messages=%s",
                    conversation_id,
                    pages,
                    scanned,
                )
                return None

            if page is None:
                return None
            pages += 1
            scanned += len(page)
            for message in page:
                candidate = _mirror_note_message_id(
                    message,
                    conversation_id=conversation_id,
                    provider_message_id=wamid,
                )
                if candidate is not None:
                    matches.add(candidate)

            if len(matches) > 1:
                # Two different Chatwoot messages claim the same wamid inside the
                # region this scan is responsible for. Never pick one.
                logger.debug(
                    "chatwoot: mirror note not proven conversation_id=%s reason=ambiguous_matches "
                    "pages=%s messages=%s match_count=%s",
                    conversation_id,
                    pages,
                    scanned,
                    len(matches),
                )
                return None
            if matches:
                # Proof in hand. Stop here: reading older pages could only cost
                # latency under a held lock, and a long history must not be able
                # to veto a target that was already proven.
                return next(iter(matches))

            if len(page) < _MIRROR_NOTE_PAGE_SIZE:
                # Short (or empty) page: the walked history is proven to end here
                # and the note is not in it.
                logger.debug(
                    "chatwoot: mirror note not proven conversation_id=%s reason=not_in_history pages=%s messages=%s",
                    conversation_id,
                    pages,
                    scanned,
                )
                return None

            if pages >= _MIRROR_NOTE_MAX_PAGES:
                logger.debug(
                    "chatwoot: mirror note not proven conversation_id=%s reason=page_budget_exhausted "
                    "pages=%s messages=%s",
                    conversation_id,
                    pages,
                    scanned,
                )
                return None

            next_cursor = _page_boundary_message_id(page)
            if next_cursor is None:
                logger.debug(
                    "chatwoot: mirror note not proven conversation_id=%s reason=no_pagination_cursor "
                    "pages=%s messages=%s",
                    conversation_id,
                    pages,
                    scanned,
                )
                return None
            if cursor is not None and next_cursor >= cursor:
                logger.debug(
                    "chatwoot: mirror note not proven conversation_id=%s reason=cursor_not_advancing "
                    "pages=%s messages=%s",
                    conversation_id,
                    pages,
                    scanned,
                )
                return None
            cursor = next_cursor

    def _multipart_headers(self) -> dict[str, str]:
        """Auth headers WITHOUT a Content-Type.

        The ordinary :meth:`_headers` pins ``application/json``, which would
        make a multipart body unparseable. The boundary belongs to the HTTP
        client — it is generated per request together with the body it
        describes, and composing one here would be a second source of truth for
        the same string.
        """
        headers = {"api_access_token": self._api_token}
        if self._forwarded_proto:
            headers["X-Forwarded-Proto"] = self._forwarded_proto
        return headers

    async def send_incoming_attachment(
        self,
        conversation_id: int,
        *,
        attachment: bytes,
        filename: str,
        mime_type: str,
        source_id: str,
        content: str = "",
    ) -> int:
        """Create ONE incoming message carrying one file attachment.

        ``multipart/form-data``, because Chatwoot takes an attachment only as an
        uploaded file — there is no JSON field for bytes. The JSON path of
        :meth:`send_message` is untouched and still serves every text message.

        ``private`` is omitted, not sent as ``False``: Chatwoot answers 422 when
        an incoming message carries that field at all, which is the same rule
        :meth:`send_message` already follows for ``message_type="incoming"``.

        ``source_id`` is the Meta wamid. It is what makes a later
        reconciliation possible, and it is NOT relied upon as a uniqueness
        constraint — an API inbox does not enforce one, so the duplicate
        question is answered by :meth:`find_incoming_audio_message` or
        :meth:`find_incoming_video_message`, whichever matches the type that
        was uploaded.

        ``content`` is the operator-visible text of the SAME message, which is
        how a WhatsApp caption arrives next to its file instead of as a second
        message. It is omitted entirely when empty rather than sent as ``""``,
        so an uncaptioned attachment is not given a blank body.

        Raises :class:`ChatwootAttachmentError`, which states whether the
        outcome is actually known. The response body is never logged: it echoes
        the message and the contact's details.
        """
        url = self._api(f"/conversations/{conversation_id}/messages")
        data: dict[str, str] = {
            "message_type": "incoming",
            "source_id": source_id,
        }
        if content:
            data["content"] = content
        files = [("attachments[]", (filename, attachment, mime_type))]

        try:
            res = await self._client.post(
                url,
                headers=self._multipart_headers(),
                data=data,
                files=files,
            )
        except _NEVER_SENT_ERRORS as exc:
            # The request never reached a connected socket: no connection was
            # established, or none was ever taken from the pool. Chatwoot
            # therefore cannot hold the attachment. Releasing the attempt lets
            # a later pass for the same wamid deliver the recording.
            logger.warning(
                "chatwoot: incoming attachment not sent conversation_id=%s error_type=%s",
                conversation_id,
                type(exc).__name__,
            )
            raise ChatwootAttachmentError(
                f"not_sent:{type(exc).__name__}",
                outcome_unknown=False,
            ) from None
        except Exception as exc:
            # Everything else is ambiguous and must stay so. A read timeout
            # means the request WAS sent and the answer was lost; a write error
            # or a write timeout means part of the body went out and nobody
            # knows how much of it Chatwoot kept. Calling any of those a clean
            # failure is how a lost response becomes a second recording.
            logger.warning(
                "chatwoot: incoming attachment transport error conversation_id=%s error_type=%s",
                conversation_id,
                type(exc).__name__,
            )
            raise ChatwootAttachmentError(
                f"transport_error:{type(exc).__name__}",
                outcome_unknown=True,
            ) from None

        if res.status_code == 422 or res.status_code >= 500:
            # Chatwoot 4.11.1 also returns 422 when a callback raises after
            # the message and attachment have been committed.
            logger.warning(
                "chatwoot: incoming attachment outcome unknown conversation_id=%s status=%s",
                conversation_id,
                res.status_code,
            )
            raise ChatwootAttachmentError(f"http_{res.status_code}", outcome_unknown=True)
        if res.status_code >= 400:
            # A refusal. Chatwoot did not create the message, so this is a
            # clean failure and nothing has to be reconciled.
            final = _attachment_refusal_is_final(res)
            logger.warning(
                "chatwoot: incoming attachment refused conversation_id=%s status=%s final=%s",
                conversation_id,
                res.status_code,
                final,
            )
            raise ChatwootAttachmentError(
                f"http_{res.status_code}",
                outcome_unknown=False,
                final_refusal=final,
            )

        try:
            payload = res.json()
        except ValueError:
            raise ChatwootAttachmentError("malformed_json", outcome_unknown=True) from None
        message_id = _positive_chatwoot_id(payload.get("id")) if isinstance(payload, dict) else None
        if message_id is None:
            # Accepted, but we cannot name what it created. The attachment may
            # well be in the conversation already.
            raise ChatwootAttachmentError("missing_message_id", outcome_unknown=True)
        return message_id

    async def find_incoming_audio_message(
        self,
        conversation_id: int,
        source_id: str,
    ) -> IncomingMediaLookup:
        """Has an inbound AUDIO with this ``source_id`` already landed here?

        The reconciliation that makes an attachment POST safe to repeat — or,
        more precisely, the one that makes a blind repeat unnecessary. It is
        asked BEFORE the POST, so a redelivered webhook or a resumed event
        never creates a second recording, and again AFTER a POST whose outcome
        is unknown.

        Bounded exactly like the mirror-note scan and for the same reason: it
        runs inline while the ``WhatsAppEvent`` row is locked and events are
        processed serially. One absolute wall-clock deadline is enforced with
        ``asyncio.timeout`` as a real cancellation boundary and re-checked after
        every await, so a late answer is never accepted as evidence; the page
        budget bounds how deep the walk may go.

        Never returns a guess. Every failure mode comes back as an INCONCLUSIVE
        result with its own reason code, and the caller is required to treat
        that differently from a proven absence.
        """
        return await self._find_incoming_media_message(
            conversation_id,
            source_id,
            match=_incoming_audio_message_id,
            scan_label="inbound audio",
        )

    async def find_incoming_video_message(
        self,
        conversation_id: int,
        source_id: str,
    ) -> IncomingMediaLookup:
        """Has an inbound VIDEO with this ``source_id`` already landed here?

        The audio reconciliation, asked about a video attachment, and bounded
        the same way for the same reason. The attachment type is part of the
        question rather than a detail of it: a conversation can hold a customer
        recording and a customer clip, and only a message whose attachment is a
        VIDEO proves that THIS delivery landed.

        Never returns a guess, exactly like the audio scan: every failure mode
        comes back inconclusive with its own reason code, and the caller must
        treat that differently from a proven absence.
        """
        return await self._find_incoming_media_message(
            conversation_id,
            source_id,
            match=_incoming_video_message_id,
            scan_label="inbound video",
        )

    async def _find_incoming_media_message(
        self,
        conversation_id: int,
        source_id: str,
        *,
        match: _IncomingMediaMatcher,
        scan_label: str,
    ) -> IncomingMediaLookup:
        """One bounded reconciliation scan. See the two callers above."""
        deadline = _monotonic() + _INBOUND_ATTACHMENT_TOTAL_DEADLINE_SEC
        try:
            async with asyncio.timeout(_INBOUND_ATTACHMENT_TOTAL_DEADLINE_SEC):
                return await self._scan_for_incoming_media(
                    conversation_id,
                    source_id,
                    deadline=deadline,
                    match=match,
                    scan_label=scan_label,
                )
        except TimeoutError:
            return IncomingMediaLookup(message_id=None, conclusive=False, reason="deadline_cancelled")

    async def _scan_for_incoming_media(
        self,
        conversation_id: int,
        source_id: str,
        *,
        deadline: float,
        match: _IncomingMediaMatcher,
        scan_label: str,
    ) -> IncomingMediaLookup:
        """Walk the conversation for one inbound attachment. See the caller."""
        matches: set[int] = set()
        cursor: int | None = None
        pages = 0
        scanned = 0

        def inconclusive(reason: str) -> IncomingMediaLookup:
            logger.debug(
                "chatwoot: %s lookup inconclusive conversation_id=%s reason=%s pages=%s messages=%s",
                scan_label,
                conversation_id,
                reason,
                pages,
                scanned,
            )
            return IncomingMediaLookup(message_id=None, conclusive=False, reason=reason)

        while True:
            remaining = deadline - _monotonic()
            if remaining <= 0:
                return inconclusive("deadline_exceeded")

            page = await self._conversation_messages_page(
                conversation_id,
                before=cursor,
                timeout=min(_MIRROR_NOTE_PAGE_TIMEOUT_SEC, remaining),
                scan_label=scan_label,
            )

            # Re-checked after the await and before the page is read, for the
            # same reason the mirror scan does it: an HTTPX timeout bounds
            # network stages, not the wall-clock time this coroutine spent.
            if deadline - _monotonic() <= 0:
                return inconclusive("deadline_exceeded_after_response")

            if page is None:
                # Transport error, non-200, or a body that is not a messages
                # payload. A malformed page is never read as "no more messages".
                return inconclusive("page_unusable")
            pages += 1
            scanned += len(page)
            for message in page:
                candidate = match(
                    message,
                    conversation_id=conversation_id,
                    source_id=source_id,
                )
                if candidate is not None:
                    matches.add(candidate)

            if len(matches) > 1:
                # Two different messages claim the same wamid. Adopting either
                # would assert something nobody proved, and posting again would
                # make it three.
                return inconclusive("ambiguous_matches")
            if matches:
                logger.info(
                    "chatwoot: %s already present conversation_id=%s pages=%s",
                    scan_label,
                    conversation_id,
                    pages,
                )
                return IncomingMediaLookup(
                    message_id=next(iter(matches)),
                    conclusive=True,
                    reason="found",
                )

            if len(page) < _MIRROR_NOTE_PAGE_SIZE:
                # A short or empty page proves the walked history ends here,
                # and the message is not in it. This is the one outcome that
                # licenses a POST.
                return IncomingMediaLookup(message_id=None, conclusive=True, reason="absent")

            if pages >= _INBOUND_ATTACHMENT_MAX_PAGES:
                return inconclusive("page_budget_exhausted")

            next_cursor = _page_boundary_message_id(page)
            if next_cursor is None:
                return inconclusive("no_pagination_cursor")
            if cursor is not None and next_cursor >= cursor:
                return inconclusive("cursor_not_advancing")
            cursor = next_cursor

    async def mirror_outbound_as_note(
        self,
        phone_e164: str,
        text: str,
        *,
        contact_name: str | None = None,
        provider_message_id: str | None = None,
    ) -> MirroredNote | None:
        """Mirror an outbound message to Chatwoot as a private agent note.

        Pattern from irida_whisper/_send_private_note:
          private=True → yellow speech bubble, visible to agents only,
          never delivered to the customer, no conflict with Meta webhook.

        Deeplink policy: attach a wa.me link only when the conversation has
        no prior inbound from the client.  Once the client has written in,
        the deeplink is redundant and pollutes the conversation view.

        ``provider_message_id`` is the exact Meta wamid of the message this note
        mirrors. When present it is written as the narrow versioned marker from
        :func:`outbound_mirror_content_attributes`.

        Returns the :class:`MirroredNote` Chatwoot created, so the caller can
        record a durable wamid → Message.id link; that link is what a later
        inbound reaction resolves its native ``in_reply_to`` from. Returns ``None``
        when the note could not be posted or Chatwoot gave no usable ids — there is
        then nothing to record, and the reaction path keeps its visible quote.

        Never raises — best-effort.
        """
        try:
            contact_id = await self.get_or_create_contact(phone_e164, name=contact_name)
            conversation_id = await self.get_or_create_conversation(contact_id)
            has_inbound = await self._conversation_has_inbound(conversation_id)
            body = text if has_inbound else append_wa_deeplink(text, phone_e164)
            msg_id = await self.send_message(
                conversation_id,
                body,
                message_type="outgoing",
                private=True,
                content_attributes=outbound_mirror_content_attributes(provider_message_id),
            )
            # DEBUG, not INFO: normal per-message mirroring. Failures below stay
            # at logger.exception.
            logger.debug(
                "Chatwoot mirror note posted msg_id=%s conv=%s phone=%s",
                msg_id,
                conversation_id,
                phone_e164,
            )
            message_id = _positive_chatwoot_id(msg_id)
            resolved_conversation_id = _positive_chatwoot_id(conversation_id)
            if message_id is None or resolved_conversation_id is None:
                return None
            return MirroredNote(conversation_id=resolved_conversation_id, message_id=message_id)
        except Exception:
            logger.exception("Chatwoot mirror failed (best-effort, ignored) phone=%s", phone_e164)
            return None
