"""Per-task admission at the transport boundary for a proof that spans providers."""

from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass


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


async def publish_provider_retry_after(seconds: float | None) -> None:
    guard = _guard.get()
    if guard is not None and seconds is not None and seconds > 0:
        await guard.on_retry_after(seconds)
