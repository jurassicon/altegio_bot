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
from contextlib import asynccontextmanager, contextmanager, nullcontext
from dataclasses import dataclass
from typing import Any, AsyncIterator, Awaitable, Callable, Final, Iterator, Mapping, Protocol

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


@contextmanager
def _suspended(budget: "SupportsSuspend") -> Iterator[None]:
    """*budget* stood down for the duration of a block."""
    budget.suspend()
    try:
        yield
    finally:
        budget.resume()


class SupportsSuspend(Protocol):
    """A caller's own read budget, which this limiter can stand down.

    Two calls rather than a duration, because the duration is not known when the
    wait begins: a gate already held by somebody else can last as long as that
    holder's own wait, and there is no bound on it worth guessing.
    """

    def suspend(self) -> None: ...

    def resume(self) -> None: ...


class QuotaExhausted(Exception):
    """The next permit is later than the caller may wait."""


class WorkspacePaused(QuotaExhausted):
    """The workspace told the KEY to wait, and the wait is past the deadline.

    Its own class because the two lead somewhere different. An exhausted window
    is this process having spent its own allowance; this is EasyWeek answering
    429 with a ``Retry-After`` and every read on that key — other rows of this
    preview, and a preview for another branch — having to honour it. A caller
    reports it with its own reason so an operator is not told that the
    workspace faltered when it asked to be left alone.
    """

    def __init__(self, *, status_code: int | None = None) -> None:
        super().__init__()
        self.status_code = status_code


@dataclass
class ReadProgress:
    """Transport evidence for one row, retained if its task is cancelled."""

    count: int = 0
    retry_status: int | None = None
    own_retry_after_blocks: bool = False
    cooldown_while_queued: bool = False

    def record_attempt(self) -> None:
        self.count += 1
        # A new physical GET needs its own response, even on the same URL.
        self.retry_status = None
        self.own_retry_after_blocks = False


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
        # The instant before which NOTHING on this key may be read, because the
        # workspace said so. One value for the whole quota, because the 429 was
        # about the key rather than about the request that happened to receive
        # it: holding back only the row that was refused would send the next row
        # — or a parallel preview for another branch — straight back into the
        # limiter it just tripped.
        self._paused_until = float("-inf")
        self._waiting: dict[asyncio.Timeout, tuple[float, ReadProgress | None]] = {}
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

    def defer_for(self, seconds: float) -> float | None:
        """Hold every read on this key back for *seconds* from now.

        Called with each ``Retry-After`` the client is told, whether or not that
        request then waits on it. Only ever moves the barrier later: two 429s in
        flight must not let the shorter one shorten the longer one's pause.
        Return the end of this particular instruction, even when the shared
        barrier is already later, so its recipient can attribute its own stop.
        """
        if seconds <= 0:
            return None
        until = self._clock() + float(seconds)
        if until > self._paused_until:
            self._paused_until = until
            for waiter, (deadline, progress) in self._waiting.items():
                if until >= deadline and not waiter.expired():
                    if progress is not None:
                        # A deadline may cancel the task before its wakeup runs.
                        progress.cooldown_while_queued = True
                    waiter.reschedule(0)
        return until

    def paused_for(self) -> float:
        """Seconds until this key may be read again; ``0.0`` when it may now."""
        return max(0.0, self._paused_until - self._clock())

    def pause_outlasts(self, deadline: float | None) -> bool:
        return deadline is not None and self._paused_until >= deadline

    @asynccontextmanager
    async def waiting_to_read(
        self, deadline: float | None, progress: ReadProgress | None = None
    ) -> AsyncIterator[None]:
        """Abandon a queued wait when a newly announced pause rules out its next GET."""
        if deadline is None:
            yield
            return
        if self.pause_outlasts(deadline):
            if progress is not None:
                progress.cooldown_while_queued = True
            raise WorkspacePaused
        wakeup = asyncio.timeout(None)
        try:
            async with wakeup:
                self._waiting[wakeup] = (deadline, progress)
                yield
                # A gate may have been released in the same event-loop turn
                # as the 429, before the scheduled wakeup ran.
                if self.pause_outlasts(deadline):
                    raise WorkspacePaused
        except TimeoutError:
            if wakeup.expired():
                raise WorkspacePaused from None
            raise
        finally:
            self._waiting.pop(wakeup, None)

    async def acquire(
        self,
        *,
        deadline: float | None = None,
        budget: SupportsSuspend | None = None,
        progress: ReadProgress | None = None,
    ) -> float:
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
        # Asked BEFORE the gate, so a caller whose deadline is already inside a
        # pause the workspace ordered is told at once rather than queueing behind
        # whoever is sitting that pause out. A short preview running beside a long
        # one has to get its answer now: the answer cannot change by waiting, and
        # waiting for it is the whole of its budget.
        entered = self._clock()
        # Suspended for the WHOLE acquisition and from its first instant: the
        # queue for the gate, the pause the workspace ordered and the wait for
        # the window are all time this caller is not talking to EasyWeek, and a
        # read budget that counted any of it expired on a provider answering
        # every request. Suspending beats handing time back afterwards — a
        # hand-back arrives after the timer it was meant to protect has fired —
        # and beats lending a fixed amount, which needs a bound on how long
        # somebody else's hold can last, and there is none.
        if budget is not None:
            budget.suspend()
        try:
            async with self.waiting_to_read(deadline, progress), self._gate:
                while True:
                    now = self._clock()
                    # The workspace's own instruction comes first: a key that has
                    # been told to wait may not be read even if this process has
                    # permits to spare.
                    if self._paused_until > now:
                        if self.pause_outlasts(deadline):
                            raise WorkspacePaused
                        await self._sleep(max(0.0, self._paused_until - now))
                        continue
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
        finally:
            if budget is not None:
                budget.resume()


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

    Wraps the four reads §47.1 uses and nothing else: this is not a general
    client proxy, and a method it does not name is deliberately unreachable
    through it.
    """

    def __init__(
        self,
        inner: Any,
        *,
        quota: ReadQuota,
        deadline: float | None = None,
        budget: SupportsSuspend | None = None,
        on_attempt: Callable[[], None] | None = None,
        progress: ReadProgress | None = None,
    ) -> None:
        self._inner = inner
        self._quota = quota
        self._deadline = deadline
        self._budget = budget
        self._on_attempt = on_attempt
        self._progress = progress

    async def _permit(self) -> None:
        # The caller's read budget is stood down for the whole of the wait, from
        # its first instant. The phase's overall deadline is NOT: that is the
        # bound §47.1 asks for and it is what keeps this bounded.
        await self._quota.acquire(deadline=self._deadline, budget=self._budget, progress=self._progress)

    def _record_attempt(self) -> None:
        if self._progress is not None:
            self._progress.record_attempt()
        if self._on_attempt is not None:
            self._on_attempt()

    @contextmanager
    def _observing(self) -> Iterator[None]:
        """Watch the client's own transport attempts and Retry-After answers.

        A synthetic reader offers neither hook. It needs neither: it makes
        exactly the request it was asked for and answers it itself, so one call
        is one attempt and that is recorded here instead. Which side counts is
        decided by what the reader can report, never guessed — the number has to
        mean "requests that really went out" on both.
        """
        hook = getattr(self._inner, "observing", None)
        if hook is None:
            self._record_attempt()
            yield
            return
        last_status: int | None = None

        def observe_retry_after(seconds: float) -> None:
            own_until = self._quota.defer_for(seconds)
            if self._progress is not None:
                self._progress.own_retry_after_blocks = (
                    own_until is not None and self._deadline is not None and own_until >= self._deadline
                )

        @asynccontextmanager
        async def before_retry(status_code: int | None, mandatory: bool) -> AsyncIterator[None]:
            nonlocal last_status
            last_status = status_code
            if self._progress is not None:
                self._progress.retry_status = status_code
            async with self._quota.waiting_to_read(self._deadline, self._progress):
                with _suspended(self._budget) if mandatory and self._budget is not None else nullcontext():
                    yield

        with hook(
            on_attempt=self._record_attempt,
            on_retry_after=observe_retry_after,
            # Both retry waits observe new workspace cooldowns. Only a delay
            # required by the provider is outside the candidate's read budget.
            on_pause=before_retry,
        ):
            try:
                yield
            except WorkspacePaused:
                # The pause may arrive during the delay or while the repeat
                # queues for a permit afterwards. Keep only THIS read's status.
                raise WorkspacePaused(status_code=last_status) from None

    def _barrier(self) -> Any:
        # The client asks this between a retry delay and the repeat request. A
        # synthetic reader has no such hook and needs none: it makes exactly the
        # request it was asked for.
        hook = getattr(self._inner, "retry_barrier", None)
        return hook(self._permit) if hook is not None else nullcontext()

    async def get_booking(self, booking_uuid: str) -> dict[str, Any]:
        await self._permit()
        with self._barrier(), self._observing():
            return await self._inner.get_booking(booking_uuid)

    async def get_customer(self, customer_uuid: str) -> dict[str, Any]:
        await self._permit()
        with self._barrier(), self._observing():
            return await self._inner.get_customer(customer_uuid)

    async def list_customer_bookings(
        self, customer_uuid: str, page: int, per_page: int = CUSTOMER_BOOKINGS_PER_PAGE
    ) -> dict[str, Any]:
        await self._permit()
        with self._barrier(), self._observing():
            return await self._inner.list_customer_bookings(customer_uuid, page, per_page)

    async def list_customers(self, *, params: Mapping[str, Any]) -> dict[str, Any]:
        """One page of the workspace-wide customer lookup, also on the allowance.

        §44.2's identity confirmation walks this list, so its pages are requests
        like any other: a preview that proved identities for free would spend the
        key's minute without anything counting it.
        """
        await self._permit()
        with self._barrier(), self._observing():
            return await self._inner.list_customers(params=params)


__all__ = [
    "QUOTA_WINDOW_SECONDS",
    "WORKSPACE_READS_PER_MINUTE",
    "WORKSPACE_READ_BUDGET_PER_MINUTE",
    "QuotaExhausted",
    "QuotaLimitedReader",
    "SupportsSuspend",
    "WorkspacePaused",
    "ReadProgress",
    "ReadQuota",
    "reset_workspace_read_quota",
    "workspace_read_quota",
]
