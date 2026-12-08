"""Inbound WhatsApp audio retrieval from the Meta Graph API.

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
* the body is counted as it streams and abandoned the moment it passes Meta's
  own 16 MB ceiling for audio, so a mis-declared ``file_size`` cannot turn into
  unbounded memory. The declared size is checked first, as a cheap refusal, and
  is never trusted as the guarantee.

What this module deliberately does NOT do: transcode, transcribe, persist, or
retry. The bytes are returned in memory to the caller, which forwards them to
Chatwoot inside the same event transaction.

Nothing here logs or raises a token, a download URL, a phone number, a webhook
body, or a single byte of audio. Every failure is an :class:`InboundMediaError`
carrying a stable technical reason code.
"""

from __future__ import annotations

import asyncio
import logging
import re
from dataclasses import dataclass
from typing import Final
from urllib.parse import quote, urlsplit

import httpx

from altegio_bot.settings import settings

logger = logging.getLogger(__name__)

# Meta's published ceiling for a WhatsApp audio file. Enforced on the declared
# size AND on the bytes actually received, because the two can disagree.
INBOUND_AUDIO_MAX_BYTES: Final[int] = 16 * 1024 * 1024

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


def normalize_audio_mime_type(value: object) -> str | None:
    """The base media type of *value*, lowercased, or ``None``.

    Meta sends a voice note as ``audio/ogg; codecs=opus``, so the parameters
    have to come off before the type is compared with anything. A non-string is
    a malformed leaf and degrades to ``None`` rather than reaching ``.split``
    on something that has no such method.
    """
    if not isinstance(value, str):
        return None
    base = value.split(";", 1)[0].strip().lower()
    return base or None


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


def safe_audio_filename(media_id: str, mime_type: str) -> str:
    """A filename composed from the media id and the proven media type."""
    stem = _UNSAFE_FILENAME_CHARS.sub("", media_id)[:_FILENAME_STEM_MAX_CHARS].strip("._-") or "audio"
    return f"wa-audio-{stem}.{_AUDIO_EXTENSIONS.get(mime_type, 'bin')}"


# ---------------------------------------------------------------------------
# Keeping Meta's signed media URL out of HTTPX's own request log
# ---------------------------------------------------------------------------
#
# HTTPX logs EVERY request at INFO through the "httpx" logger:
#
#     HTTP Request: GET <url> "HTTP/1.1 200 OK"
#
# and the url comes straight out of `record.args`. For a media download that url
# is the short-lived link Meta signed: its host, its path and its query are all
# credential material, and the worker runs at INFO in production, so the whole
# thing was being written to the application log and archived with it.
#
# Raising HTTPX's level in a test hides the record from the TEST, not from
# production, so the redaction has to live here. The record is rewritten rather
# than dropped: the method, the HTTP version, the status and the HOST all
# survive — which is what makes a 401, a 410 or a redirect diagnosable — while
# the path and the query do not.
#
# Only URLs whose host is a trusted Meta media host are touched, so Chatwoot,
# Altegio and EasyWeek request logs read exactly as they did before.
_HTTPX_LOGGER_NAME: Final[str] = "httpx"


def _redact_media_url(value: object) -> object:
    """``https://host/<redacted>`` for a Meta media URL, else *value* unchanged."""
    if isinstance(value, httpx.URL):
        url = value
    elif isinstance(value, str) and "://" in value:
        try:
            url = httpx.URL(value)
        except Exception:
            return value
    else:
        return value
    if not is_trusted_media_host(url.host):
        return value
    return f"{url.scheme}://{url.host}/<redacted>"


class MediaUrlRedactingFilter(logging.Filter):
    """Rewrites Meta media URLs out of a log record's interpolation arguments.

    A ``logging.Filter`` is used rather than a formatter because it runs before
    any handler sees the record, so every destination the deployment configures
    — stdout, a file, an aggregator — gets the redacted form. It always returns
    ``True``: nothing is suppressed, only rewritten.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        args = record.args
        if not isinstance(args, tuple):
            return True
        redacted = tuple(_redact_media_url(arg) for arg in args)
        if redacted != args:
            record.args = redacted
        return True


def _ensure_httpx_url_redaction() -> None:
    """Install the redaction on the ``httpx`` logger once per process.

    Idempotent and cheap, and called at the start of every retrieval rather than
    at import time: a module-level side effect would depend on import order,
    while this cannot run later than the first media request it protects.
    """
    httpx_logger = logging.getLogger(_HTTPX_LOGGER_NAME)
    for existing in httpx_logger.filters:
        if isinstance(existing, MediaUrlRedactingFilter):
            return
    httpx_logger.addFilter(MediaUrlRedactingFilter())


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

    return download_url.strip(), normalize_audio_mime_type(data.get("mime_type")), declared_size


async def _download_bytes(http: httpx.AsyncClient, *, token: str, url: str) -> bytes:
    """Stream one media file, following only trusted redirects, size-bounded."""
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
                if declared is not None and declared.strip().isdigit() and int(declared) > INBOUND_AUDIO_MAX_BYTES:
                    raise InboundMediaError("media_too_large")

                chunks: list[bytes] = []
                total = 0
                async for chunk in res.aiter_bytes(_DOWNLOAD_CHUNK_BYTES):
                    total += len(chunk)
                    if total > INBOUND_AUDIO_MAX_BYTES:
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
    a single byte is downloaded.
    """
    token = (settings.whatsapp_access_token or "").strip()
    if not token:
        raise InboundMediaError("media_access_not_configured")

    media = media_id.strip() if isinstance(media_id, str) else ""
    route = phone_number_id.strip() if isinstance(phone_number_id, str) else ""
    if not media or not route:
        raise InboundMediaError("media_request_incomplete")

    _ensure_httpx_url_redaction()

    try:
        # One client, closed by its own context manager on success, on failure
        # and on cancellation — so an abandoned download cannot leak a
        # connection back into the worker loop.
        async with httpx.AsyncClient(follow_redirects=False) as http:
            try:
                async with asyncio.timeout(_MEDIA_TOTAL_DEADLINE_SEC):
                    audio = await _retrieve_audio_with_one_retry(
                        http,
                        token=token,
                        media_id=media,
                        phone_number_id=route,
                        declared_mime_type=declared_mime_type,
                        voice=voice,
                    )
            except TimeoutError:
                # Raised by `asyncio.timeout` itself. An outer cancellation is
                # re-raised as CancelledError by the same context manager and
                # is therefore NOT caught here.
                raise InboundMediaError("media_deadline_exceeded") from None
    except InboundMediaError as exc:
        logger.info("inbound_media: audio retrieval refused reason=%s", exc.reason)
        raise

    logger.info(
        "inbound_media: audio retrieved mime=%s bytes=%s voice=%s",
        audio.mime_type,
        audio.size_bytes,
        audio.voice,
    )
    return audio


async def _retrieve_audio_with_one_retry(
    http: httpx.AsyncClient,
    *,
    token: str,
    media_id: str,
    phone_number_id: str,
    declared_mime_type: object,
    voice: bool,
) -> InboundAudio:
    """One retrieval, plus ONE more attempt when the first failure was a moment.

    Both attempts run inside the caller's single wall-clock budget, and the
    second one starts from the metadata leg again — so a stale signed link is
    replaced by a fresh one read with the ORIGINAL media id and
    ``phone_number_id``, rather than by retrying a URL that has already expired.

    Only :attr:`InboundMediaError.retryable` failures get the second attempt. A
    missing token, an unusable route, an unsupported media type, a file over
    Meta's ceiling and an untrusted host all fail on the first one, because the
    second would be the same request with the same answer.

    An external cancellation is ``asyncio.CancelledError``, which is not an
    ``InboundMediaError``: it is never caught here and propagates at once.
    """
    for attempt in range(1, _MEDIA_MAX_ATTEMPTS + 1):
        try:
            return await _retrieve_audio(
                http,
                token=token,
                media_id=media_id,
                phone_number_id=phone_number_id,
                declared_mime_type=declared_mime_type,
                voice=voice,
            )
        except InboundMediaError as exc:
            if attempt >= _MEDIA_MAX_ATTEMPTS or not exc.retryable:
                raise
            logger.info(
                "inbound_media: retrying audio retrieval attempt=%s reason=%s",
                attempt,
                exc.reason,
            )
    # Unreachable: the loop either returns or raises on its last attempt.
    raise InboundMediaError("media_retry_exhausted")


async def _retrieve_audio(
    http: httpx.AsyncClient,
    *,
    token: str,
    media_id: str,
    phone_number_id: str,
    declared_mime_type: object,
    voice: bool,
) -> InboundAudio:
    """Metadata, then the bytes. Inside the caller's wall-clock budget."""
    download_url, metadata_mime, declared_size = await _fetch_media_metadata(
        http,
        token=token,
        media_id=media_id,
        phone_number_id=phone_number_id,
    )

    mime_type = metadata_mime or normalize_audio_mime_type(declared_mime_type)
    if mime_type is None:
        raise InboundMediaError("media_unknown_mime")
    if mime_type not in SUPPORTED_AUDIO_MIME_TYPES:
        raise InboundMediaError("media_unsupported_mime")
    if declared_size is not None and declared_size > INBOUND_AUDIO_MAX_BYTES:
        raise InboundMediaError("media_too_large")

    content = await _download_bytes(http, token=token, url=download_url)
    return InboundAudio(
        content=content,
        mime_type=mime_type,
        filename=safe_audio_filename(media_id, mime_type),
        voice=bool(voice),
    )


__all__ = [
    "INBOUND_AUDIO_MAX_BYTES",
    "SUPPORTED_AUDIO_MIME_TYPES",
    "InboundAudio",
    "InboundMediaError",
    "MediaUrlRedactingFilter",
    "download_inbound_audio",
    "is_trusted_media_host",
    "normalize_audio_mime_type",
    "safe_audio_filename",
]
