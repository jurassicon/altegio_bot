"""Inbound WhatsApp media retrieval from the Meta Graph API.

Two requests, never one. Meta does not serve a media file from a stable URL:
``GET /{media_id}`` answers with metadata that contains a SHORT-LIVED download
link, and only that link serves the bytes. Both legs need the same bearer
token, which is why the trusted-host rule below is not decoration — following a
redirect to somebody else's host with the ``Authorization`` header still
attached would hand them a token that can send WhatsApp messages as the salon.
An untrusted hop is therefore refused BEFORE the request is made, not stripped
of its header afterwards.

Three independent bounds, because a failure of any one of them would be a
failure of all of them. The inbound worker calls this while the ``WhatsAppEvent``
row is locked ``FOR UPDATE`` and events are processed serially, so:

* every request carries an HTTPX timeout — the network-stage guard;
* the whole retrieval runs inside one ``asyncio.timeout`` — a real cancellation
  boundary, because an HTTPX timeout bounds inactivity rather than wall-clock
  time, so a transport that keeps dribbling bytes can outlive it;
* the body is counted as it streams and abandoned the moment it passes the
  16 MiB inbound ceiling, so a mis-declared ``file_size`` cannot turn into
  unbounded memory. The declared size is checked first, as a cheap refusal, and
  is never trusted as the guarantee.

Audio and video share all three bounds, the trusted-host rule and the two-step
retrieval, and they deliberately do NOT share the MIME acceptance test. Each
message type has its own supported set, checked against the type Meta's
metadata reports — so an ``audio`` message whose media is really ``video/mp4``
is refused as unsupported rather than quietly delivered as a recording, and a
``video`` message whose media is an audio file is refused the same way. One
shared "any media type we like" set would accept both and lose that distinction.

What this module deliberately does NOT do: transcode, transcribe, persist, or
retry. The bytes are returned in memory to the caller, which forwards them to
Chatwoot inside the same event transaction.

Nothing here logs or raises a token, a download URL, a phone number, a webhook
body, a caption, or a single byte of the file. Every failure is an
:class:`InboundMediaError` carrying a stable technical reason code.
"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Final
from urllib.parse import quote, urlsplit

import httpx

from altegio_bot.request_log_redaction import ensure_request_log_redaction
from altegio_bot.settings import settings

logger = logging.getLogger(__name__)

# Meta's published ceiling for a WhatsApp audio file. Enforced on the declared
# size AND on the bytes actually received, because the two can disagree.
INBOUND_AUDIO_MAX_BYTES: Final[int] = 16 * 1024 * 1024

# The inbound ceiling for a WhatsApp video, deliberately the SAME 16 MiB this
# project already enforces for audio rather than Meta's larger published video
# limit. One number is the one a reviewer can check against what the worker
# actually holds in memory while an event row is locked, and raising it is a
# separate decision with its own evidence — not a side effect of adding a
# second media type. Kept as its own module-level constant, not an alias, so
# the two ceilings can be moved independently later and so a test can raise
# one without silently raising the other.
INBOUND_VIDEO_MAX_BYTES: Final[int] = 16 * 1024 * 1024

# The audio media types Meta accepts on WhatsApp, each with the extension its
# Chatwoot attachment gets. A WhatsApp voice note is `audio/ogg` with an opus
# codec parameter; an ordinary audio file uploaded from the gallery is any of
# the others. The supported set is DERIVED from this map so the two can never
# drift into "supported but no extension".
_AUDIO_EXTENSIONS: Final[dict[str, str]] = {
    "audio/aac": "aac",
    "audio/amr": "amr",
    "audio/mp4": "m4a",
    "audio/mpeg": "mp3",
    "audio/ogg": "ogg",
}

SUPPORTED_AUDIO_MIME_TYPES: Final[frozenset[str]] = frozenset(_AUDIO_EXTENSIONS)

# The video media types this project delivers, which for now is the one the
# WhatsApp client itself produces and the one the task scopes: MP4. Everything
# else a client can attach — 3GPP, a QuickTime file picked from the gallery, a
# video sent as `document` — is refused with `media_unsupported_mime` and left
# to a later decision, because each of those needs its own answer about whether
# Chatwoot's player can show it. The set is derived from the extension map for
# the same reason the audio one is.
_VIDEO_EXTENSIONS: Final[dict[str, str]] = {
    "video/mp4": "mp4",
}

SUPPORTED_VIDEO_MIME_TYPES: Final[frozenset[str]] = frozenset(_VIDEO_EXTENSIONS)

# Hosts the bearer token may be sent to. `graph.facebook.com` serves the
# metadata; Meta's answer points the download at its own CDN, historically
# `lookaside.fbsbx.com` and the `*.fbcdn.net` / `*.whatsapp.net` families. An
# entry matches the host itself or any subdomain of it. The configured graph
# host is added at call time so a deployment that points `WHATSAPP_GRAPH_URL`
# at a proxy keeps working without widening this list for everybody.
_TRUSTED_MEDIA_DOMAINS: Final[frozenset[str]] = frozenset(
    {
        "facebook.com",
        "fbcdn.net",
        "fbsbx.com",
        "whatsapp.net",
    }
)

# One absolute wall-clock budget for metadata + download TOGETHER, retry
# included, enforced as a cancellation boundary. The retry below does not extend
# it: two attempts share one budget, because the budget is spent with the event
# row locked and events are processed serially, so a slow media fetch must not
# be able to delay every following event twice over.
_MEDIA_TOTAL_DEADLINE_SEC: Final[float] = 24.0

# Per-request network guards, additional to the budget above and never the
# guarantee. Sized so one whole attempt fits comfortably inside the budget and
# two attempts can usually both run; when they cannot, the budget wins and the
# failure is `media_deadline_exceeded`, not a third attempt.
_MEDIA_METADATA_TIMEOUT_SEC: Final[float] = 5.0
_MEDIA_DOWNLOAD_TIMEOUT_SEC: Final[float] = 9.0

# One extra attempt, never more. A second safe READ is worth it — a stale signed
# link and a momentary 503 are both ordinary and both recover immediately — but
# a third would only spend the budget a customer's recording is waiting on.
_MEDIA_MAX_ATTEMPTS: Final[int] = 2

# Statuses worth one more try. 404/410 on the DOWNLOAD leg specifically means
# the short-lived link went stale, and the retry re-reads the metadata with the
# original media id, so the second attempt carries a fresh link by construction.
_RETRYABLE_METADATA_STATUSES: Final[frozenset[int]] = frozenset({408, 429})
_RETRYABLE_DOWNLOAD_STATUSES: Final[frozenset[int]] = frozenset({404, 408, 410, 429})

# Redirect hops allowed on the download leg. Each one is re-checked against the
# trusted-host rule before it is followed.
_MEDIA_MAX_REDIRECTS: Final[int] = 3
_REDIRECT_STATUSES: Final[frozenset[int]] = frozenset({301, 302, 303, 307, 308})

_DOWNLOAD_CHUNK_BYTES: Final[int] = 64 * 1024

# Everything outside this class is dropped from a composed filename, so a media
# id can never introduce a path separator, a NUL or a multipart header break.
_UNSAFE_FILENAME_CHARS: Final = re.compile(r"[^A-Za-z0-9._-]+")
_FILENAME_STEM_MAX_CHARS: Final[int] = 64


class InboundMediaError(RuntimeError):
    """An inbound media retrieval that failed, named by a safe reason code.

    ``reason`` is a stable technical token meant for ``event.error`` and logs.
    It never contains a token, a download URL, a phone number, a webhook body
    or audio — an HTTP status is the most specific thing it carries.

    ``retryable`` says whether ONE more safe read could plausibly succeed: a
    transport blip, a momentary server error, a stale signed link. It is
    deliberately false for everything that describes the request rather than the
    moment — a missing token, an unusable route, an unsupported media type, a
    file over Meta's ceiling, an untrusted host, an expired budget. Retrying
    those would spend a customer's recording's time to get the same answer.
    """

    def __init__(self, reason: str, *, retryable: bool = False) -> None:
        self.reason = reason
        self.retryable = retryable
        super().__init__(reason)


@dataclass(frozen=True)
class InboundAudio:
    """One inbound audio file, in memory, ready to be forwarded.

    ``mime_type`` is the normalized base type (no codec parameters), proven to
    be one of :data:`SUPPORTED_AUDIO_MIME_TYPES`. ``filename`` is composed here
    rather than taken from the payload, so Chatwoot is never handed a name the
    sender chose.
    """

    content: bytes
    mime_type: str
    filename: str
    voice: bool

    @property
    def size_bytes(self) -> int:
        return len(self.content)


@dataclass(frozen=True)
class InboundVideo:
    """One inbound video file, in memory, ready to be forwarded.

    ``mime_type`` is the normalized base type, proven to be one of
    :data:`SUPPORTED_VIDEO_MIME_TYPES`, and ``filename`` is composed here from
    the media id rather than taken from the payload — a sender-chosen name is
    never handed to Chatwoot's multipart upload.

    A separate type from :class:`InboundAudio` on purpose, and not a shared one
    with a ``kind`` field: ``voice`` is a property of a recording and means
    nothing for a video, and a caption is the operator-visible text that
    travels with this file rather than a property of the bytes, so it stays
    with the caller that read it from the webhook.
    """

    content: bytes
    mime_type: str
    filename: str

    @property
    def size_bytes(self) -> int:
        return len(self.content)


def normalize_media_mime_type(value: object) -> str | None:
    """The base media type of *value*, lowercased, or ``None``.

    Normalization only, and deliberately no acceptance test: Meta sends a voice
    note as ``audio/ogg; codecs=opus`` and can attach parameters to a video type
    too, so the parameters have to come off before the type is compared with
    anything. WHICH normalized types are allowed is decided per message type,
    by the caller's :data:`SUPPORTED_AUDIO_MIME_TYPES` or
    :data:`SUPPORTED_VIDEO_MIME_TYPES`.

    A non-string is a malformed leaf and degrades to ``None`` rather than
    reaching ``.split`` on something that has no such method.
    """
    if not isinstance(value, str):
        return None
    base = value.split(";", 1)[0].strip().lower()
    return base or None


def normalize_audio_mime_type(value: object) -> str | None:
    """:func:`normalize_media_mime_type`, kept under its original name."""
    return normalize_media_mime_type(value)


def normalize_video_mime_type(value: object) -> str | None:
    """:func:`normalize_media_mime_type`, named for the video call sites."""
    return normalize_media_mime_type(value)


@dataclass(frozen=True)
class _MediaKind:
    """Everything that differs between one inbound media type and another.

    Pulled into one value so the retrieval, the bounds, the trusted-host rule
    and the retry are written once and the per-type decisions stay visible side
    by side. ``extensions`` is the same map each public supported-set is derived
    from at module level, which is what keeps a type from ever becoming
    "supported but has no extension".

    ``supported`` and ``max_bytes`` are callables, not values, and that is
    load-bearing twice over. They read the module-level constant at call time,
    so each message type's acceptance set and ceiling stay ordinary module
    constants — the published contract a reader checks and a sensitivity check
    mutates — and mutating one type's does not move the other's. Capturing the
    values here instead would make this dataclass a second, shadow copy of the
    contract that the public names no longer govern.
    """

    label: str
    extensions: Mapping[str, str]
    filename_prefix: str
    supported: Callable[[], frozenset[str]]
    max_bytes: Callable[[], int]


_AUDIO_KIND: Final[_MediaKind] = _MediaKind(
    label="audio",
    extensions=_AUDIO_EXTENSIONS,
    filename_prefix="wa-audio",
    supported=lambda: SUPPORTED_AUDIO_MIME_TYPES,
    max_bytes=lambda: INBOUND_AUDIO_MAX_BYTES,
)

_VIDEO_KIND: Final[_MediaKind] = _MediaKind(
    label="video",
    extensions=_VIDEO_EXTENSIONS,
    filename_prefix="wa-video",
    supported=lambda: SUPPORTED_VIDEO_MIME_TYPES,
    max_bytes=lambda: INBOUND_VIDEO_MAX_BYTES,
)


def _graph_base() -> str:
    return (settings.whatsapp_graph_url or "https://graph.facebook.com").strip().rstrip("/")


def _api_version() -> str:
    return (settings.whatsapp_api_version or "v20.0").strip().strip("/")


def _configured_graph_host() -> str | None:
    host = (urlsplit(_graph_base()).hostname or "").strip().lower().rstrip(".")
    return host or None


def is_trusted_media_host(host: object) -> bool:
    """Whether the bearer token may be sent to *host*.

    Exact match or a subdomain of one of the trusted parents. Suffix matching is
    done on a dotted boundary on purpose: a plain ``endswith("fbcdn.net")``
    would also accept ``evil-fbcdn.net``.
    """
    if not isinstance(host, str):
        return False
    candidate = host.strip().lower().rstrip(".")
    if not candidate:
        return False
    configured = _configured_graph_host()
    if configured is not None and candidate == configured:
        return True
    return any(candidate == domain or candidate.endswith(f".{domain}") for domain in _TRUSTED_MEDIA_DOMAINS)


def _safe_media_filename(media_id: str, mime_type: str, *, kind: _MediaKind) -> str:
    """A filename composed from the media id and the proven media type."""
    stem = _UNSAFE_FILENAME_CHARS.sub("", media_id)[:_FILENAME_STEM_MAX_CHARS].strip("._-") or kind.label
    return f"{kind.filename_prefix}-{stem}.{kind.extensions.get(mime_type, 'bin')}"


def safe_audio_filename(media_id: str, mime_type: str) -> str:
    """A filename composed from the media id and the proven audio type."""
    return _safe_media_filename(media_id, mime_type, kind=_AUDIO_KIND)


def safe_video_filename(media_id: str, mime_type: str) -> str:
    """A filename composed from the media id and the proven video type.

    Chatwoot renders the player from the part's declared MIME type, but the
    filename is what an operator downloads and what the browser falls back to,
    so it carries the real container extension rather than a generic one.
    """
    return _safe_media_filename(media_id, mime_type, kind=_VIDEO_KIND)


def _auth_headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _require_trusted_download_url(url: str) -> None:
    """Narrow one download URL, or refuse it before any request is made."""
    try:
        parsed = httpx.URL(url)
    except Exception:
        raise InboundMediaError("media_download_url_malformed") from None
    if parsed.scheme != "https":
        raise InboundMediaError("media_download_url_not_https")
    if not is_trusted_media_host(parsed.host):
        raise InboundMediaError("media_untrusted_download_host")


async def _fetch_media_metadata(
    http: httpx.AsyncClient,
    *,
    token: str,
    media_id: str,
    phone_number_id: str,
) -> tuple[str, str | None, int | None]:
    """``(download_url, mime_type, declared_size)`` for one media id.

    ``phone_number_id`` is the business number of the route the message
    actually arrived on, which is what scopes the lookup to this deployment's
    own media rather than to whatever number happens to be configured first.
    """
    url = f"{_graph_base()}/{_api_version()}/{quote(media_id, safe='')}"
    try:
        res = await http.get(
            url,
            headers=_auth_headers(token),
            params={"phone_number_id": phone_number_id},
            timeout=_MEDIA_METADATA_TIMEOUT_SEC,
        )
    except (httpx.HTTPError, httpx.StreamError) as exc:
        raise InboundMediaError(
            f"media_metadata_transport_error:{type(exc).__name__}",
            retryable=True,
        ) from None

    if res.status_code != 200:
        raise InboundMediaError(
            f"media_metadata_http_{res.status_code}",
            retryable=res.status_code >= 500 or res.status_code in _RETRYABLE_METADATA_STATUSES,
        )

    try:
        data = res.json()
    except ValueError:
        raise InboundMediaError("media_metadata_malformed_json") from None
    if not isinstance(data, dict):
        raise InboundMediaError("media_metadata_malformed_payload")

    download_url = data.get("url")
    if not isinstance(download_url, str) or not download_url.strip():
        raise InboundMediaError("media_metadata_without_url")

    declared_size = data.get("file_size")
    if isinstance(declared_size, bool) or not isinstance(declared_size, int):
        declared_size = None

    return download_url.strip(), normalize_media_mime_type(data.get("mime_type")), declared_size


async def _download_bytes(http: httpx.AsyncClient, *, token: str, url: str, max_bytes: int) -> bytes:
    """Stream one media file, following only trusted redirects, size-bounded.

    ``max_bytes`` is the ceiling of the message type being retrieved, passed in
    rather than read from a module constant here, so the two call sites cannot
    end up enforcing one type's limit on the other's bytes.
    """
    current = url
    for _ in range(_MEDIA_MAX_REDIRECTS + 1):
        # Checked BEFORE the request, so the token is never sent to an
        # untrusted host — not even once, not even to be redirected away.
        _require_trusted_download_url(current)
        try:
            async with http.stream(
                "GET",
                current,
                headers=_auth_headers(token),
                timeout=_MEDIA_DOWNLOAD_TIMEOUT_SEC,
            ) as res:
                if res.status_code in _REDIRECT_STATUSES:
                    location = res.headers.get("location")
                    if not location or not location.strip():
                        raise InboundMediaError("media_redirect_without_location")
                    current = str(httpx.URL(current).join(location.strip()))
                    continue

                if res.status_code != 200:
                    raise InboundMediaError(
                        f"media_download_http_{res.status_code}",
                        retryable=(res.status_code >= 500 or res.status_code in _RETRYABLE_DOWNLOAD_STATUSES),
                    )

                declared = res.headers.get("content-length")
                if declared is not None and declared.strip().isdigit() and int(declared) > max_bytes:
                    raise InboundMediaError("media_too_large")

                chunks: list[bytes] = []
                total = 0
                async for chunk in res.aiter_bytes(_DOWNLOAD_CHUNK_BYTES):
                    total += len(chunk)
                    if total > max_bytes:
                        # Raising inside the stream context aborts the
                        # connection instead of reading the rest of the body.
                        raise InboundMediaError("media_too_large")
                    chunks.append(chunk)
                if total == 0:
                    raise InboundMediaError("media_download_empty", retryable=True)
                return b"".join(chunks)
        except InboundMediaError:
            raise
        except (httpx.HTTPError, httpx.StreamError) as exc:
            raise InboundMediaError(
                f"media_download_transport_error:{type(exc).__name__}",
                retryable=True,
            ) from None

    raise InboundMediaError("media_too_many_redirects")


async def download_inbound_audio(
    *,
    media_id: object,
    phone_number_id: object,
    declared_mime_type: object = None,
    voice: bool = False,
) -> InboundAudio:
    """Retrieve one inbound WhatsApp audio file from Meta.

    Raises :class:`InboundMediaError` for every failure, including a deadline
    that expires, so the caller has one exception type and one safe reason code
    to persist. An EXTERNAL cancellation (worker shutdown) still propagates as
    ``asyncio.CancelledError`` and is never reported as a media failure.

    The media type is taken from Meta's metadata, which is authoritative, and
    only falls back to the type the webhook declared when the metadata carries
    none. Anything outside :data:`SUPPORTED_AUDIO_MIME_TYPES` is refused before
    a single byte is downloaded — including ``video/mp4``, which is a real
    payload shape and not a hypothetical one, and must never arrive in Chatwoot
    as a recording.
    """
    retrieved = await _download_inbound_media(
        kind=_AUDIO_KIND,
        media_id=media_id,
        phone_number_id=phone_number_id,
        declared_mime_type=declared_mime_type,
        extra_log=f" voice={bool(voice)}",
    )
    return InboundAudio(
        content=retrieved.content,
        mime_type=retrieved.mime_type,
        filename=retrieved.filename,
        voice=bool(voice),
    )


async def download_inbound_video(
    *,
    media_id: object,
    phone_number_id: object,
    declared_mime_type: object = None,
) -> InboundVideo:
    """Retrieve one inbound WhatsApp video file from Meta.

    The same two requests, the same trusted-host rule, the same three bounds and
    the same single retry as the audio path, because every one of those is a
    property of Meta's media API rather than of the file's contents. What is NOT
    shared is the acceptance test: only :data:`SUPPORTED_VIDEO_MIME_TYPES` is
    allowed here, so an ``audio/ogg`` media behind a ``video`` message is
    refused instead of being delivered as a video Chatwoot cannot play.

    No ``voice`` argument: it is a property of a recording, and Meta does not
    set it on a video.
    """
    retrieved = await _download_inbound_media(
        kind=_VIDEO_KIND,
        media_id=media_id,
        phone_number_id=phone_number_id,
        declared_mime_type=declared_mime_type,
    )
    return InboundVideo(
        content=retrieved.content,
        mime_type=retrieved.mime_type,
        filename=retrieved.filename,
    )


@dataclass(frozen=True)
class _RetrievedMedia:
    """The bytes of one media file and the two facts proven about them."""

    content: bytes
    mime_type: str
    filename: str


async def _download_inbound_media(
    *,
    kind: _MediaKind,
    media_id: object,
    phone_number_id: object,
    declared_mime_type: object,
    extra_log: str = "",
) -> _RetrievedMedia:
    """One inbound media retrieval, bounded, retried once, deadline-capped.

    Shared by both message types. Every failure, a deadline that expires
    included, leaves as an :class:`InboundMediaError` so the caller has one
    exception type and one safe reason code to persist; an EXTERNAL
    cancellation (worker shutdown) still propagates as
    ``asyncio.CancelledError`` and is never reported as a media failure.
    """
    token = (settings.whatsapp_access_token or "").strip()
    if not token:
        raise InboundMediaError("media_access_not_configured")

    media = media_id.strip() if isinstance(media_id, str) else ""
    route = phone_number_id.strip() if isinstance(phone_number_id, str) else ""
    if not media or not route:
        raise InboundMediaError("media_request_incomplete")

    ensure_request_log_redaction()

    try:
        # One client, closed by its own context manager on success, on failure
        # and on cancellation — so an abandoned download cannot leak a
        # connection back into the worker loop.
        async with httpx.AsyncClient(follow_redirects=False) as http:
            try:
                async with asyncio.timeout(_MEDIA_TOTAL_DEADLINE_SEC):
                    retrieved = await _retrieve_media_with_one_retry(
                        http,
                        kind=kind,
                        token=token,
                        media_id=media,
                        phone_number_id=route,
                        declared_mime_type=declared_mime_type,
                    )
            except TimeoutError:
                # Raised by `asyncio.timeout` itself. An outer cancellation is
                # re-raised as CancelledError by the same context manager and
                # is therefore NOT caught here.
                raise InboundMediaError("media_deadline_exceeded") from None
    except InboundMediaError as exc:
        logger.info("inbound_media: %s retrieval refused reason=%s", kind.label, exc.reason)
        raise

    # The proven type and the byte count only — never the media id, the signed
    # download URL, the phone number, a caption or a byte of the file.
    logger.info(
        "inbound_media: %s retrieved mime=%s bytes=%s%s",
        kind.label,
        retrieved.mime_type,
        len(retrieved.content),
        extra_log,
    )
    return retrieved


async def _retrieve_media_with_one_retry(
    http: httpx.AsyncClient,
    *,
    kind: _MediaKind,
    token: str,
    media_id: str,
    phone_number_id: str,
    declared_mime_type: object,
) -> _RetrievedMedia:
    """One retrieval, plus ONE more attempt when the first failure was a moment.

    Both attempts run inside the caller's single wall-clock budget, and the
    second one starts from the metadata leg again — so a stale signed link is
    replaced by a fresh one read with the ORIGINAL media id and
    ``phone_number_id``, rather than by retrying a URL that has already expired.

    Only :attr:`InboundMediaError.retryable` failures get the second attempt. A
    missing token, an unusable route, an unsupported media type, a file over the
    ceiling and an untrusted host all fail on the first one, because the second
    would be the same request with the same answer.

    An external cancellation is ``asyncio.CancelledError``, which is not an
    ``InboundMediaError``: it is never caught here and propagates at once.
    """
    for attempt in range(1, _MEDIA_MAX_ATTEMPTS + 1):
        try:
            return await _retrieve_media(
                http,
                kind=kind,
                token=token,
                media_id=media_id,
                phone_number_id=phone_number_id,
                declared_mime_type=declared_mime_type,
            )
        except InboundMediaError as exc:
            if attempt >= _MEDIA_MAX_ATTEMPTS or not exc.retryable:
                raise
            logger.info(
                "inbound_media: retrying %s retrieval attempt=%s reason=%s",
                kind.label,
                attempt,
                exc.reason,
            )
    # Unreachable: the loop either returns or raises on its last attempt.
    raise InboundMediaError("media_retry_exhausted")


async def _retrieve_media(
    http: httpx.AsyncClient,
    *,
    kind: _MediaKind,
    token: str,
    media_id: str,
    phone_number_id: str,
    declared_mime_type: object,
) -> _RetrievedMedia:
    """Metadata, then the bytes. Inside the caller's wall-clock budget.

    The media type is taken from Meta's metadata, which is authoritative, and
    falls back to the type the webhook declared only when the metadata carries
    none. It is then checked against THIS message type's supported set, which is
    what keeps an ``audio`` message from delivering a video and a ``video``
    message from delivering a recording.
    """
    download_url, metadata_mime, declared_size = await _fetch_media_metadata(
        http,
        token=token,
        media_id=media_id,
        phone_number_id=phone_number_id,
    )

    max_bytes = kind.max_bytes()
    mime_type = metadata_mime or normalize_media_mime_type(declared_mime_type)
    if mime_type is None:
        raise InboundMediaError("media_unknown_mime")
    if mime_type not in kind.supported():
        raise InboundMediaError("media_unsupported_mime")
    if declared_size is not None and declared_size > max_bytes:
        raise InboundMediaError("media_too_large")

    content = await _download_bytes(http, token=token, url=download_url, max_bytes=max_bytes)
    return _RetrievedMedia(
        content=content,
        mime_type=mime_type,
        filename=_safe_media_filename(media_id, mime_type, kind=kind),
    )


__all__ = [
    "INBOUND_AUDIO_MAX_BYTES",
    "INBOUND_VIDEO_MAX_BYTES",
    "SUPPORTED_AUDIO_MIME_TYPES",
    "SUPPORTED_VIDEO_MIME_TYPES",
    "InboundAudio",
    "InboundMediaError",
    "InboundVideo",
    "download_inbound_audio",
    "download_inbound_video",
    "is_trusted_media_host",
    "normalize_audio_mime_type",
    "normalize_media_mime_type",
    "normalize_video_mime_type",
    "safe_audio_filename",
    "safe_video_filename",
]
