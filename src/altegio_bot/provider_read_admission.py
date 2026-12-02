"""Per-task admission at the transport boundary for a proof that spans providers."""

from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

import httpx


@dataclass(frozen=True)
class _ReadGuard:
    before_get: Callable[[], Awaitable[None]]
    on_retry_after: Callable[[float], Awaitable[None]]


_guard: ContextVar[_ReadGuard | None] = ContextVar("provider_read_guard", default=None)


@contextmanager
def guard_provider_reads(
    before_get: Callable[[], Awaitable[None]], *, on_retry_after: Callable[[float], Awaitable[None]]
) -> Iterator[None]:
    token = _guard.set(_ReadGuard(before_get, on_retry_after))
    try:
        yield
    finally:
        _guard.reset(token)


async def admit_provider_get() -> None:
    guard = _guard.get()
    if guard is not None:
        await guard.before_get()


@asynccontextmanager
async def provider_get(
    client: httpx.AsyncClient, url: str, **kwargs: Any
) -> AsyncIterator[tuple[httpx.Response, Callable[[float], Awaitable[None]] | None]]:
    """Let scheduled readers record throttling headers before reading or closing the body."""
    guard = _guard.get()
    if guard is None:
        yield await client.get(url, **kwargs), None
        return
    async with client.stream("GET", url, **kwargs) as response:
        yield response, guard.on_retry_after
