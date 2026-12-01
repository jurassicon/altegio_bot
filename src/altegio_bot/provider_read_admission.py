"""Per-task admission at the transport boundary for a proof that spans providers."""

from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar

_before_get: ContextVar[Callable[[], Awaitable[None]] | None] = ContextVar("provider_before_get", default=None)


@contextmanager
def guard_provider_reads(check: Callable[[], Awaitable[None]]) -> Iterator[None]:
    token = _before_get.set(check)
    try:
        yield
    finally:
        _before_get.reset(token)


async def admit_provider_get() -> None:
    check = _before_get.get()
    if check is not None:
        await check()
