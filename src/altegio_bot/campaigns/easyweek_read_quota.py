"""The EasyWeek read quota, as a thing the process can actually run out of.

Why a limiter and not just a concurrency gate
---------------------------------------------
Concurrency bounds how many requests are in flight; it says nothing about how
many are made per minute. Two slow requests at a time can still be 120 requests
a minute if each takes half a second, and EasyWeek allows 60 per key. The key is
one workspace's key: previews for two different branches created at the same
time, the voucher stages, the zero-counter diagnostic and a webhook's own retry
all spend from the same 60. So the limiter is process-wide and keyed by nothing
— there is only one quota to model.

What counts as a request
------------------------
Every GET that leaves this process, including the ones the HTTP client makes on
its own. A retry is a second request: the client sleeps for the server's
``Retry-After`` or its own backoff and then asks again, and a limiter that only
saw the first call would under-count exactly when the workspace is already
telling us to slow down. :class:`QuotaLimitedReader` therefore installs the
client's own retry barrier, so the repeat has to take a permit too.

Running out is an answer
------------------------
When the next permit is further away than the caller's deadline, waiting for it
is not an option and guessing is not either. :class:`QuotaExhausted` is raised,
and the caller records uncertainty with its own reason. That is deliberately not
the same outcome as a refusal about the customer.

Time is injected
----------------
``clock`` and ``sleep`` are parameters, so the window can be tested against a
controlled clock rather than by waiting a real minute.
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from contextlib import nullcontext
from typing import Any, Awaitable, Callable, Final

from altegio_bot.easyweek_client import CUSTOMER_BOOKINGS_PER_PAGE

# EasyWeek's documented allowance for one API key.
WORKSPACE_READS_PER_MINUTE: Final = 60
QUOTA_WINDOW_SECONDS: Final = 60.0
# A margin below the documented ceiling. The window is measured by our clock and
# the provider measures it by theirs; spending the last permit of every minute
# would make the two disagree at exactly the wrong moment. It also leaves room
# for the reads this process makes outside any limiter — a webhook's own lookup,
# say — so a preview cannot be the reason one of those is rate-limited.
WORKSPACE_READ_BUDGET_PER_MINUTE: Final = 50


class QuotaExhausted(Exception):
    """The next permit is later than the caller may wait."""


class ReadQuota:
    """A sliding-window permit pool for outbound EasyWeek reads.

    Sliding rather than fixed buckets: a fixed minute boundary allows a double
    burst across it (60 at :59 and 60 at :01), which is precisely the shape that
    gets a key throttled.
    """

    def __init__(
        self,
        *,
        limit: int = WORKSPACE_READ_BUDGET_PER_MINUTE,
        window: float = QUOTA_WINDOW_SECONDS,
        clock: Callable[[], float] | None = None,
        sleep: Callable[[float], Awaitable[None]] | None = None,
    ) -> None:
        self._limit = max(1, int(limit))
        self._window = float(window)
        # `time.monotonic`, not the loop's clock: the same reading is available
        # to a caller computing a deadline without having to be on the loop.
        self._clock = clock or time.monotonic
        self._sleep = sleep or asyncio.sleep
        self._grants: deque[float] = deque()
        # Serialises the decision AND the wait, so waiters are admitted in order
        # and two tasks cannot both read "one permit left" and both take it.
        self._gate = asyncio.Lock()

    @property
    def limit(self) -> int:
        return self._limit

    def now(self) -> float:
        """This quota's own reading of the clock.

        Callers build their deadline from here rather than from
        ``time.monotonic`` directly, so a test that controls the window's clock
        controls the deadline on the same scale.
        """
        return self._clock()

    def _prune(self, now: float) -> None:
        horizon = now - self._window
        while self._grants and self._grants[0] <= horizon:
            self._grants.popleft()

    def granted_within_window(self) -> int:
        """How many permits the current window has already spent."""
        self._prune(self._clock())
        return len(self._grants)

    async def acquire(self, *, deadline: float | None = None) -> float:
        """Take one permit, waiting for it if the window is full.

        ``deadline`` is an instant on the same clock. ``QuotaExhausted`` is
        raised when the permit would only become free after it — including when
        the deadline has already passed, because a caller out of time must not
        spend a request it can no longer use.

        Returns the seconds actually spent waiting for the permit, so a caller
        can tell its own read timeout that this time was not EasyWeek being slow.
        That distinction is the difference between a preview of twenty-one people
        completing and most of it timing out: three reads each is sixty-three
        requests, the window holds fifty, so somebody always waits — and a
        per-candidate read timeout that counted the wait would expire on a
        perfectly healthy API.
        """
        entered = self._clock()
        async with self._gate:
            while True:
                now = self._clock()
                self._prune(now)
                if len(self._grants) < self._limit:
                    if deadline is not None and now >= deadline:
                        raise QuotaExhausted
                    self._grants.append(now)
                    return max(0.0, now - entered)
                ready_at = self._grants[0] + self._window
                if deadline is not None and ready_at > deadline:
                    raise QuotaExhausted
                await self._sleep(max(0.0, ready_at - now))


_process_quota: ReadQuota | None = None


def workspace_read_quota() -> ReadQuota:
    """The one quota this process shares, created on the running loop.

    Built lazily for the same reason the workspace concurrency gate is: a
    module-level object binds to whichever loop imported the module, which in
    tests is not the loop the reads run on.
    """
    global _process_quota
    if _process_quota is None:
        _process_quota = ReadQuota()
    return _process_quota


def reset_workspace_read_quota() -> None:
    """Drop the process quota. For tests that own their own clock."""
    global _process_quota
    _process_quota = None


class QuotaLimitedReader:
    """A read-only EasyWeek reader that spends permits for every request.

    Wraps the three reads §47.1 uses and nothing else: this is not a general
    client proxy, and a method it does not name is deliberately unreachable
    through it.
    """

    def __init__(
        self,
        inner: Any,
        *,
        quota: ReadQuota,
        deadline: float | None = None,
        on_wait: Callable[[float], None] | None = None,
    ) -> None:
        self._inner = inner
        self._quota = quota
        self._deadline = deadline
        self._on_wait = on_wait

    async def _permit(self) -> None:
        waited = await self._quota.acquire(deadline=self._deadline)
        if waited > 0.0 and self._on_wait is not None:
            # Queueing for the workspace's own allowance is not EasyWeek being
            # slow, so the caller gets the chance to give its read timeout the
            # time back. The overall preview deadline is unaffected, which is
            # what keeps the phase bounded.
            self._on_wait(waited)

    def _barrier(self) -> Any:
        # The client asks this between a retry delay and the repeat request. A
        # synthetic reader has no such hook and needs none: it makes exactly the
        # request it was asked for.
        hook = getattr(self._inner, "retry_barrier", None)
        return hook(self._permit) if hook is not None else nullcontext()

    async def get_booking(self, booking_uuid: str) -> dict[str, Any]:
        await self._permit()
        with self._barrier():
            return await self._inner.get_booking(booking_uuid)

    async def get_customer(self, customer_uuid: str) -> dict[str, Any]:
        await self._permit()
        with self._barrier():
            return await self._inner.get_customer(customer_uuid)

    async def list_customer_bookings(
        self, customer_uuid: str, page: int, per_page: int = CUSTOMER_BOOKINGS_PER_PAGE
    ) -> dict[str, Any]:
        await self._permit()
        with self._barrier():
            return await self._inner.list_customer_bookings(customer_uuid, page, per_page)


__all__ = [
    "QUOTA_WINDOW_SECONDS",
    "WORKSPACE_READS_PER_MINUTE",
    "WORKSPACE_READ_BUDGET_PER_MINUTE",
    "QuotaExhausted",
    "QuotaLimitedReader",
    "ReadQuota",
    "reset_workspace_read_quota",
    "workspace_read_quota",
]
