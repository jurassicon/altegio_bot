"""Per-task admission at the transport boundary for a proof that spans providers."""

from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager, contextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

import httpx

_PublishBackoff = Callable[[float | None], Awaitable[None]]


@dataclass(frozen=True)
class _ReadGuard:
    before_get: Callable[[], Awaitable[None]]
    on_retry_after: _PublishBackoff
    on_response: Callable[[], Awaitable[None]]


_guard: ContextVar[_ReadGuard | None] = ContextVar("provider_read_guard", default=None)


@contextmanager
def guard_provider_reads(
    before_get: Callable[[], Awaitable[None]],
    *,
    on_retry_after: _PublishBackoff,
    on_response: Callable[[], Awaitable[None]],
) -> Iterator[None]:
    token = _guard.set(_ReadGuard(before_get, on_retry_after, on_response))
    try:
        yield
    finally:
        _guard.reset(token)


async def admit_provider_get() -> None:
    guard = _guard.get()
    if guard is not None:
        await guard.before_get()


async def provider_headers_checked() -> None:
    """The transport classified the response and saved any required backoff."""
    guard = _guard.get()
    if guard is not None:
        await guard.on_response()


@asynccontextmanager
async def provider_get(
    client: httpx.AsyncClient, url: str, **kwargs: Any
) -> AsyncIterator[tuple[httpx.Response, _PublishBackoff | None]]:
    """Let scheduled readers record throttling headers before reading or closing the body."""
    guard = _guard.get()
    if guard is None:
        yield await client.get(url, **kwargs), None
        return
    response = await client.send(client.build_request("GET", url, **kwargs), stream=True)
    try:
        yield response, guard.on_retry_after
    except BaseException:
        # Preserve a classified response or cancellation through connection cleanup.
        with suppress(httpx.HTTPError, OSError):
            await response.aclose()
        raise
    else:
        await response.aclose()
