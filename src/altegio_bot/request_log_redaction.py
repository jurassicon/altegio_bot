"""What the HTTP transport may say about a request it made.

HTTPX writes one INFO line per request through the ``httpx`` logger::

    HTTP Request: GET <url> "HTTP/1.1 200 OK"

with the URL interpolated from ``record.args``. The worker runs at INFO in
production, so whatever is in that URL is written to the application log and
archived with it. Two things routinely are:

* **a customer's phone number.** Resolving the Chatwoot contact for an inbound
  message is ``GET /contacts/search?q=%2B49...`` — the number itself, in the
  query, percent-encoded. A container log is not something a number can be
  taken back out of;
* **Meta's signed media link.** Its host, path and query are credential
  material: anyone holding the URL can fetch the recording.

Raising HTTPX's level would hide the line from a TEST rather than from
production, and silencing the transport entirely — which
``easyweek_log_redaction`` does deliberately for the EasyWeek namespaces —
would take away the method and the status that make an ordinary failure
diagnosable. So this module scrubs instead of silencing, and it keeps
everything an operator actually reads: the method, the host, the path, the HTTP
version and the status.

The rules, in order:

1. a URL on one of Meta's media hosts collapses to ``scheme://host/<redacted>``,
   because its path is as sensitive as its query;
2. every other URL keeps its scheme, host and path, and loses the VALUES of
   contact-shaped query parameters plus any bare or percent-encoded
   international number wherever else it appears.

Installed by :func:`ensure_request_log_redaction`, which is idempotent and is
called from :class:`ChatwootClient` construction and from the inbound media
retrieval — in both cases before the first request either of them makes, which
is the only placement that can keep a first request out of the log.
"""

from __future__ import annotations

import logging
import re
from typing import Final

import httpx

HTTPX_LOGGER_NAME: Final[str] = "httpx"

REDACTED: Final[str] = "<redacted>"

# Query parameters whose VALUE identifies a person. ``q`` is Chatwoot's contact
# search term, which is how the phone number gets into a URL in the first place;
# the others are the shapes the EasyWeek and Altegio clients use. The parameter
# NAME is kept, because "a contact search happened" is the useful half.
_CONTACT_QUERY_RE: Final = re.compile(r"((?:q|phone|phone_number|email|number)=)[^&\s\"']+", re.IGNORECASE)

# A bare international number, however else it reached the line — a path
# segment, another parameter, a redirect target. ``%2B`` is the encoded ``+``.
_PHONE_RE: Final = re.compile(r"(?:\+|%2B)\d{8,15}", re.IGNORECASE)


def _is_media_host(host: object) -> bool:
    """Whether *host* is one of Meta's media hosts.

    Imported inside the function on purpose: the trust list belongs to
    ``whatsapp_media``, which decides where the bearer token may be sent, and
    that module installs this redaction in turn. A module-level import either
    way round would be a cycle.
    """
    try:
        from altegio_bot.whatsapp_media import is_trusted_media_host
    except Exception:  # pragma: no cover - a logging filter must never raise
        # Only reachable if a record arrives while that module is still being
        # imported. Answering "not a media host" is the safe direction: the URL
        # is then scrubbed by the general rule instead of collapsed to its host.
        return False

    return is_trusted_media_host(host)


def scrub_url_text(text: str) -> str:
    """Remove contact values and phone numbers from one URL-bearing string."""
    scrubbed = _CONTACT_QUERY_RE.sub(rf"\1{REDACTED}", text)
    return _PHONE_RE.sub(REDACTED, scrubbed)


def redact_url_argument(value: object) -> object:
    """Redact one log-record argument if it is a URL, else return it unchanged.

    Rewriting the ARGUMENT rather than the formatted message keeps HTTPX's
    ``%s``/``%d`` placeholders intact, so the method, the HTTP version and the
    status code are still interpolated normally.
    """
    if isinstance(value, httpx.URL):
        url = value
    elif isinstance(value, str) and "://" in value:
        try:
            url = httpx.URL(value)
        except Exception:
            return scrub_url_text(value)
    else:
        return value

    if _is_media_host(url.host):
        return f"{url.scheme}://{url.host}/{REDACTED}"
    return scrub_url_text(str(url))


class RequestLogRedactingFilter(logging.Filter):
    """Scrubs URLs out of a transport log record without dropping the record.

    A ``logging.Filter`` rather than a formatter, because a filter runs before
    any handler sees the record: every destination the deployment configures —
    stdout, a file, an aggregator — gets the scrubbed form, and a handler added
    later cannot miss it. It always returns ``True``; nothing is suppressed.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            return self._redact(record)
        except Exception:  # pragma: no cover - a broken record must not block a request
            return True

    def _redact(self, record: logging.LogRecord) -> bool:
        args = record.args
        if isinstance(args, tuple) and args:
            redacted = tuple(redact_url_argument(arg) for arg in args)
            if redacted != args:
                record.args = redacted
            return True
        # A record with no interpolation arguments carries its URL in the
        # message itself. Scrubbing the message is the fallback, not the main
        # path, because it cannot preserve placeholders.
        if isinstance(record.msg, str) and "://" in record.msg:
            scrubbed = scrub_url_text(record.msg)
            if scrubbed != record.msg:
                record.msg = scrubbed
        return True


def ensure_request_log_redaction() -> None:
    """Install the redaction on the ``httpx`` logger once per process.

    Idempotent and cheap. Deliberately NOT a module-level side effect: that
    would depend on import order, while a call from the client constructor and
    from the media retrieval cannot run later than the first request either of
    them makes.

    The logger's LEVEL is not touched. Lowering it would be a silencing policy,
    and the method and status this keeps are what an operator reads when a
    Chatwoot or Meta call starts failing.
    """
    httpx_logger = logging.getLogger(HTTPX_LOGGER_NAME)
    for existing in httpx_logger.filters:
        if isinstance(existing, RequestLogRedactingFilter):
            return
    httpx_logger.addFilter(RequestLogRedactingFilter())


__all__ = [
    "HTTPX_LOGGER_NAME",
    "REDACTED",
    "RequestLogRedactingFilter",
    "ensure_request_log_redaction",
    "redact_url_argument",
    "scrub_url_text",
]
