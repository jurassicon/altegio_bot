"""The one Meta request this canary may make (§36).

Deliberately not the shared provider
------------------------------------
``MetaCloudProvider`` is the right tool for campaign traffic: it caches senders,
logs what it sent, and lives behind a worker that retries. Every one of those is
wrong here. The parameter list contains a bearer secret, so it must never reach
a log line; and the whole safety model rests on the request happening at most
once, so it must not sit behind anything whose job is to try again.

So this module owns its own client, sends one POST, and classifies the answer
into three outcomes and no fourth.

Accepted is not delivered
-------------------------
A 2xx with a message id means Meta took responsibility for the message. It does
not mean a phone displayed it. ``delivered`` and ``read`` are only ever written
by a webhook naming this exact message id.

Doubt is not failure
--------------------
A timeout, a reset, a 429, a 5xx, a 409, an unreadable 2xx or a 2xx without a
message id all mean the same thing: the message may be on its way to a real
person and we cannot prove otherwise. They are UNKNOWN — never retried, never
refunded automatically, always escalated to a human. Only a refusal Meta itself
attributes to the request, before acting on it, is a rejection — and even that
does not re-open the send, because the ledger allows one attempt per lifetime.
"""

from __future__ import annotations

import asyncio
import json
import logging
import zlib
from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack
from dataclasses import dataclass
from datetime import datetime
from types import TracebackType
from typing import Any, Final

import httpx

from altegio_bot.easyweek_client import _parse_retry_after
from altegio_bot.settings import settings
from altegio_bot.utils import utcnow

logger = logging.getLogger("easyweek_voucher_delivery")

# Outcome vocabulary. A caller maps these to ledger states; nothing else.
DELIVERY_ACCEPTED: Final = "provider_accepted"
DELIVERY_UNKNOWN: Final = "unknown"
DELIVERY_REJECTED: Final = "rejected"

# Stable, PII-free reasons. None of them carries a body, a number or a parameter.
REASON_TIMEOUT: Final = "meta_timeout"
REASON_TRANSPORT: Final = "meta_transport_failure"
REASON_UNREADABLE: Final = "meta_unreadable_response"
REASON_NO_MESSAGE_ID: Final = "meta_no_message_id"
REASON_RATE_LIMITED: Final = "meta_rate_limited"
REASON_CONFLICT: Final = "meta_conflict"
REASON_SERVER_ERROR: Final = "meta_server_error"
REASON_REDIRECT: Final = "meta_redirect_refused"
REASON_REJECTED: Final = "meta_rejected_request"

# Statuses whose refusal Meta decided before acting on the message. Everything
# else in the 4xx range stays unknown: a 409 may mean the message already
# exists, and a 429 may have been counted after the handler ran.
_PROVEN_REJECTION_STATUSES: Final = frozenset({400, 401, 403, 404, 422})
_REDIRECT_STATUSES: Final = frozenset({301, 302, 303, 307, 308})

_DEFAULT_TIMEOUT: Final = httpx.Timeout(connect=5.0, read=20.0, write=10.0, pool=5.0)


class DeliveryInterrupted(BaseException):
    """A cancellation arrived after the provider had already answered.

    The status line is a fact by then, and so is the moment it was read. The
    cancellation still belongs to the caller, so it travels with the outcome
    instead of replacing it: the ledger records what is known, and only then
    does the cancellation continue on its way.
    """

    def __init__(self, outcome: "DeliveryOutcome", cancellation: BaseException) -> None:
        super().__init__("scheduled send cancelled after its response headers")
        self.outcome = outcome
        self.cancellation = cancellation


class _BodyWithDeferredClose(httpx.AsyncByteStream):
    """Keep HTTPX framing while the ledger owns transport cleanup."""

    def __init__(self, stream: httpx.AsyncByteStream) -> None:
        self.stream = stream

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self.stream.__aiter__()


def _decode_gzip_members(encoded: bytes) -> bytes | None:
    members = []
    while encoded:
        # The gzip wrapper in zlib validates optional header CRCs, reserved
        # flags and the trailer. Each concatenated member has its own wrapper.
        decoder = zlib.decompressobj(zlib.MAX_WBITS + 16)
        members.append(decoder.decompress(encoded))
        if not decoder.eof:
            return None
        encoded = decoder.unused_data.lstrip(b"\x00")
    return b"".join(members) if members else None


async def _complete_message_body(response: httpx.Response) -> bytes | None:
    """Require a complete HTTP body and the end marker/checksum of every negotiated coding."""
    codings = [value.lower() for value in response.headers.get_list("Content-Encoding", split_commas=True)]
    if response.is_closed:
        # A pre-buffered transport may already have discarded the encoded bytes.
        if any(coding != "identity" for coding in codings):
            return None
        body = response.content
    else:
        body = b"".join([chunk async for chunk in response.aiter_raw()])
    length = response.headers.get("Content-Length")
    if length is not None and (length.lstrip("0") or "0") != str(len(body)):
        return None
    try:
        for coding in reversed(codings):
            if coding == "gzip":
                decoded = _decode_gzip_members(body)
                if decoded is None:
                    return None
                body = decoded
            elif coding == "deflate":
                # HTTPX also accepts servers' historical raw-DEFLATE variant.
                decoder = zlib.decompressobj()
                try:
                    decoded = decoder.decompress(body)
                except zlib.error:
                    decoder = zlib.decompressobj(-zlib.MAX_WBITS)
                    decoded = decoder.decompress(body)
                if not decoder.eof or decoder.unused_data:
                    return None
                body = decoded
            elif coding != "identity":
                return None
    except zlib.error:
        return None
    return body


def _retry_after(response: httpx.Response, answered: datetime | None) -> float | None:
    """The absolute moment the provider named, resolved on ONE clock reading.

    ``Retry-After`` has two forms and only one of them is a delay. An HTTP-date
    is an absolute instant, and :func:`_parse_retry_after` turns it into the
    seconds still to wait from whichever reading of the clock it is given. The
    attempt's response time is the moment the status line was read, so a
    deadline measured from a LATER reading — after the body, after a cancelled
    read, after the header was even parsed — and then counted from the earlier
    one silently shortened the pause by the gap between the two. The same
    reading answers both questions here.
    """
    return _parse_retry_after(
        response.headers.get("Retry-After"), now=answered.timestamp() if answered is not None else None
    )


@dataclass(frozen=True)
class DeliveryOutcome:
    """What one send attempt established, and nothing more.

    ``repr`` deliberately carries no payload: this object reaches exception
    handlers and log records.
    """

    outcome: str
    reason: str | None = None
    provider_message_id: str | None = None
    http_status: int | None = None
    retry_after_seconds: float | None = None
    # When the transport read the status line. An attempt's response time is a
    # fact of the answer, not of whenever the caller got round to writing it
    # down: a cancellation arriving while the body is still coming in must not
    # move it, and neither may a slow body or a busy accounting pool.
    answered_at: datetime | None = None

    @property
    def accepted(self) -> bool:
        return self.outcome == DELIVERY_ACCEPTED

    @property
    def unknown(self) -> bool:
        return self.outcome == DELIVERY_UNKNOWN

    def as_safe_dict(self) -> dict[str, Any]:
        return {
            "outcome": self.outcome,
            "reason": self.reason,
            "http_status": self.http_status,
            "provider_message_recorded": self.provider_message_id is not None,
        }


def _message_id(payload: object) -> str | None:
    """The one message id Meta returned, or ``None``.

    Exactly one: we sent exactly one message, and a response describing several
    is a response about something we do not understand.
    """
    if not isinstance(payload, dict):
        return None
    messages = payload.get("messages")
    if not isinstance(messages, list) or len(messages) != 1:
        return None
    first = messages[0]
    if not isinstance(first, dict):
        return None
    identifier = first.get("id")
    if not isinstance(identifier, str) or not identifier.strip():
        return None
    return identifier.strip()


class VoucherDeliveryClient:
    """One POST to Meta's messages endpoint, and no second one.

    The client is created and owned here with ``follow_redirects=False``: a
    307 preserves method and body, so following one would re-send the voucher
    code, Authorization header and all, wherever the response pointed.
    """

    def __init__(
        self,
        *,
        access_token: str | None = None,
        graph_url: str | None = None,
        api_version: str | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: httpx.Timeout | None = None,
    ) -> None:
        self._token = (access_token if access_token is not None else settings.whatsapp_access_token).strip()
        self._graph_url = (graph_url if graph_url is not None else settings.whatsapp_graph_url).strip().rstrip("/")
        self._api_version = (api_version if api_version is not None else settings.whatsapp_api_version).strip()
        self.defer_throttle_body = False
        # The caller's own clock, so a recorded response time is on the same
        # scale as the deadlines and windows that caller reasons about.
        self.clock: Callable[[], datetime] = utcnow
        self._response_cleanup = AsyncExitStack()
        self._client = httpx.AsyncClient(
            timeout=timeout or _DEFAULT_TIMEOUT,
            transport=transport,
            follow_redirects=False,
        )

    async def __aenter__(self) -> "VoucherDeliveryClient":
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        try:
            await self._response_cleanup.aclose()
        finally:
            await self._client.aclose()

    def configured(self) -> bool:
        return bool(self._token and self._graph_url and self._api_version)

    async def send_voucher_template(
        self,
        *,
        phone_number_id: str,
        to_e164: str,
        template_name: str,
        language: str,
        params: list[str],
    ) -> DeliveryOutcome:
        """Send the approved voucher template once. Never repeats.

        ``params`` contains the voucher code in slot two. It is used to build
        the request body and is never logged, stored or attached to the returned
        outcome — not even its length.
        """
        url = f"{self._graph_url}/{self._api_version}/{phone_number_id}/messages"
        payload = {
            "messaging_product": "whatsapp",
            "to": to_e164.lstrip("+"),
            "type": "template",
            "template": {
                "name": template_name,
                "language": {"code": language},
                "components": [
                    {
                        "type": "body",
                        "parameters": [{"type": "text", "text": value} for value in params],
                    }
                ],
            },
        }

        headers = {"Authorization": f"Bearer {self._token}"}
        status = None
        answered = None
        content = None
        try:
            if self.defer_throttle_body:
                headers["Accept-Encoding"] = "gzip, deflate"
                request = self._client.build_request("POST", url, headers=headers, json=payload)
                response = await self._client.send(request, stream=True)
                status = response.status_code
                answered = self.clock()
                delay = _retry_after(response, answered) if status == 429 or 500 <= status < 600 else None
                if status == 429 or (500 <= status < 600 and delay is not None and delay > 0):
                    # The scheduled ledger commits this answer before client cleanup.
                    # Waiting for the body or even closing the stream can lose it.
                    self._response_cleanup.push_async_callback(response.aclose)
                    return DeliveryOutcome(
                        outcome=DELIVERY_UNKNOWN,
                        reason=REASON_RATE_LIMITED if status == 429 else REASON_SERVER_ERROR,
                        http_status=status,
                        answered_at=answered,
                        retry_after_seconds=delay,
                    )
                if not response.is_closed:
                    # HTTPX releases its stream at EOF. A failure releasing the
                    # connection must not erase a complete, attributable answer.
                    stream = response.stream
                    assert isinstance(stream, httpx.AsyncByteStream)
                    self._response_cleanup.push_async_callback(stream.aclose)
                    response.stream = _BodyWithDeferredClose(stream)
                if 200 <= status < 300:
                    content = await _complete_message_body(response)
                    if content is None:
                        return DeliveryOutcome(
                            outcome=DELIVERY_UNKNOWN, reason=REASON_UNREADABLE, http_status=status, answered_at=answered
                        )
                else:
                    await response.aread()
            else:
                response = await self._client.post(url, headers=headers, json=payload)
                answered = self.clock()
        except asyncio.CancelledError as stop:
            if status is None:
                # Nothing was answered yet, so there is nothing to record.
                raise
            # The status line was read. Hand it to the caller with the
            # cancellation so the one spent attempt keeps its known facts, and
            # let the transport be closed by whoever owns the cleanup.
            logger.error("easyweek_voucher_delivery: send cancelled after status=%s — outcome UNKNOWN", status)
            self._response_cleanup.push_async_callback(response.aclose)
            raise DeliveryInterrupted(
                DeliveryOutcome(
                    outcome=DELIVERY_UNKNOWN,
                    reason=REASON_UNREADABLE,
                    http_status=status,
                    answered_at=answered,
                ),
                stop,
            ) from stop
        except httpx.TimeoutException:
            # The request may have been delivered and the answer lost.
            logger.error("easyweek_voucher_delivery: send timed out — outcome UNKNOWN, no retry")
            return DeliveryOutcome(
                outcome=DELIVERY_UNKNOWN, reason=REASON_TIMEOUT, http_status=status, answered_at=answered
            )
        except httpx.HTTPError as exc:
            # Only the exception CLASS: an httpx message can embed the full URL.
            logger.error(
                "easyweek_voucher_delivery: transport failure error_type=%s — outcome UNKNOWN, no retry",
                type(exc).__name__,
            )
            return DeliveryOutcome(
                outcome=DELIVERY_UNKNOWN, reason=REASON_TRANSPORT, http_status=status, answered_at=answered
            )

        status = response.status_code
        logger.info("easyweek_voucher_delivery: send status=%s attempts=1", status)

        if status in _REDIRECT_STATUSES:
            # Not followed, but the request did leave this process.
            return DeliveryOutcome(
                outcome=DELIVERY_UNKNOWN, reason=REASON_REDIRECT, http_status=status, answered_at=answered
            )

        if 200 <= status < 300:
            try:
                body: Any = json.loads(content) if content is not None else response.json()
            except Exception:
                body = None
            identifier = _message_id(body)
            if identifier is None:
                # A 2xx we cannot tie to a message id is not a failure we may
                # record: the message probably went out and we have nothing to
                # match a webhook against.
                logger.error("easyweek_voucher_delivery: 2xx without a usable message id — UNKNOWN")
                return DeliveryOutcome(
                    outcome=DELIVERY_UNKNOWN,
                    reason=REASON_NO_MESSAGE_ID,
                    http_status=status,
                    answered_at=answered,
                )
            return DeliveryOutcome(
                outcome=DELIVERY_ACCEPTED,
                provider_message_id=identifier,
                http_status=status,
                answered_at=answered,
            )

        if status == 429:
            return DeliveryOutcome(
                outcome=DELIVERY_UNKNOWN,
                reason=REASON_RATE_LIMITED,
                http_status=status,
                answered_at=answered,
                retry_after_seconds=_retry_after(response, answered),
            )
        if status == 409:
            return DeliveryOutcome(
                outcome=DELIVERY_UNKNOWN, reason=REASON_CONFLICT, http_status=status, answered_at=answered
            )
        if 500 <= status < 600:
            return DeliveryOutcome(
                outcome=DELIVERY_UNKNOWN,
                reason=REASON_SERVER_ERROR,
                http_status=status,
                answered_at=answered,
                retry_after_seconds=_retry_after(response, answered),
            )

        if status in _PROVEN_REJECTION_STATUSES and _carries_meta_error(response):
            # Meta's own error envelope on a status it decides before acting.
            # A rejection still does not re-open the send: the ledger allows one
            # attempt for the lifetime of the row.
            logger.error("easyweek_voucher_delivery: send rejected status=%s", status)
            return DeliveryOutcome(
                outcome=DELIVERY_REJECTED, reason=REASON_REJECTED, http_status=status, answered_at=answered
            )

        logger.error("easyweek_voucher_delivery: unattributable status=%s — UNKNOWN", status)
        return DeliveryOutcome(
            outcome=DELIVERY_UNKNOWN, reason=REASON_UNREADABLE, http_status=status, answered_at=answered
        )


def _carries_meta_error(response: httpx.Response) -> bool:
    """Did Meta answer, rather than something in front of it?

    Only the SHAPE is inspected — an ``error`` object in a JSON body. No code,
    message, trace id or subcode is read, kept or reported: a Meta error message
    can quote the request it refused.
    """
    if "json" not in response.headers.get("content-type", "").casefold():
        return False
    try:
        payload: Any = response.json()
    except Exception:
        return False
    return isinstance(payload, dict) and isinstance(payload.get("error"), dict)


__all__ = [
    "DELIVERY_ACCEPTED",
    "DELIVERY_REJECTED",
    "DELIVERY_UNKNOWN",
    "DeliveryOutcome",
    "VoucherDeliveryClient",
]
