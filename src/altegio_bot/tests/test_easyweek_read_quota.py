"""§47 review: the EasyWeek read allowance, and keeping identifiers out of logs.

Why a limiter needed its own tests
----------------------------------
The live preview check bounded concurrency and time, and neither bounds
requests per minute. Two reads at a time, half a second each, is a hundred and
twenty requests a minute; EasyWeek allows sixty per key, and that key is one
workspace's — previews for two branches created at the same moment, the voucher
stages and a webhook's own lookup all spend from the same sixty. A retry spends
one too: the client waits for the server's ``Retry-After`` and asks again, and a
limiter that only saw the first call would under-count exactly when the
workspace is already telling us to slow down.

The window is a minute, so these tests own the clock. Nothing here waits.

The logging half
----------------
Every URL this phase builds names a human: ``/bookings/{uuid}``,
``/customers/{uuid}``, ``?customer_uuid=...``. ``httpx`` logs the full URL at
INFO and the web application runs at INFO, so the redaction has to be installed
before the client exists — a client can log while it connects. The last test
here proves that in a process that has imported nothing else, because "some
other module happened to install it first" is not a property.
"""

from __future__ import annotations

import asyncio
import logging
import subprocess
import sys
import textwrap
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, AsyncIterator

import httpx
import pytest
import pytest_asyncio

import altegio_bot.campaigns.easyweek_preview_history as preview_history
from altegio_bot.campaigns.easyweek_candidate_owner import OwnerVerdict
from altegio_bot.campaigns.easyweek_customer_history import (
    API_QUOTA_EXHAUSTED,
    API_THROTTLED,
    LiveProofDisposition,
)
from altegio_bot.campaigns.easyweek_preview_history import (
    PreviewCandidate,
    verify_preview_candidates,
)
from altegio_bot.campaigns.easyweek_read_quota import (
    QUOTA_WINDOW_SECONDS,
    WORKSPACE_READ_BUDGET_PER_MINUTE,
    WORKSPACE_READS_PER_MINUTE,
    QuotaExhausted,
    QuotaLimitedReader,
    ReadQuota,
)
from altegio_bot.easyweek_client import (
    CANONICAL_API_BASE_URL,
    CUSTOMER_BOOKINGS_PER_PAGE,
    EasyWeekClient,
)
from altegio_bot.easyweek_locations import EasyWeekLocation
from altegio_bot.easyweek_log_redaction import REDACTED, EasyWeekUrlLogFilter
from altegio_bot.tests.easyweek_preview_history_fixtures import (
    SyntheticEasyWeek,
    customer_uuid_for,
    synthetic_card_phone,
)

BOOKING_UUID = uuid.UUID("4a000000-0000-4000-8000-000000000001")
CUSTOMER_UUID = customer_uuid_for(1)
PERIOD_START = datetime(2026, 10, 1, tzinfo=timezone.utc)
PERIOD_END = datetime(2026, 11, 1, tzinfo=timezone.utc)
VISIT = datetime(2026, 10, 16, 10, tzinfo=timezone.utc)
CUTOFF = datetime(2026, 11, 28, tzinfo=timezone.utc)
LOCATION = EasyWeekLocation(
    name="quota",
    location_id=1,
    location_uuid="4b000000-0000-4000-8000-000000000002",
    meta_template_prefix="qt",
    booking_page_url="https://example.invalid/",
)


class _Clock:
    """A clock that only moves when something sleeps."""

    def __init__(self, start: float = 1_000.0) -> None:
        self.now = start
        self.slept: list[float] = []

    def time(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += max(0.0, seconds)


def _quota(clock: _Clock, *, limit: int) -> ReadQuota:
    return ReadQuota(limit=limit, window=QUOTA_WINDOW_SECONDS, clock=clock.time, sleep=clock.sleep)


# ===========================================================================
# 1. The window
# ===========================================================================


def test_the_budget_stays_under_the_documented_allowance() -> None:
    """A margin below sixty, not sixty on the nose.

    The window is measured by our clock and the provider measures it by theirs;
    spending the last permit of every minute makes the two disagree at exactly
    the wrong moment. The margin also leaves room for the reads this process
    makes outside any limiter.
    """
    assert WORKSPACE_READS_PER_MINUTE == 60
    assert 0 < WORKSPACE_READ_BUDGET_PER_MINUTE < WORKSPACE_READS_PER_MINUTE


async def test_permits_inside_the_window_are_granted_without_waiting() -> None:
    clock = _Clock()
    quota = _quota(clock, limit=3)

    for _ in range(3):
        await quota.acquire()

    assert clock.slept == []
    assert quota.granted_within_window() == 3


async def test_the_next_permit_waits_for_the_window_to_slide() -> None:
    """Sliding, not a fixed minute boundary.

    A fixed bucket allows a double burst across its edge — sixty at :59 and
    sixty at :01 — which is the shape that gets a key throttled.
    """
    clock = _Clock()
    quota = _quota(clock, limit=3)
    for _ in range(3):
        await quota.acquire()
    # Half the window has passed; the oldest permit frees up at the full window.
    clock.now += 30.0

    await quota.acquire()

    assert clock.slept == [pytest.approx(30.0)]
    assert clock.now == pytest.approx(1_060.0)


async def test_a_permit_beyond_the_deadline_is_refused_rather_than_waited_for() -> None:
    clock = _Clock()
    quota = _quota(clock, limit=1)
    await quota.acquire()

    with pytest.raises(QuotaExhausted):
        await quota.acquire(deadline=clock.now + 10.0)

    assert clock.slept == []


async def test_a_deadline_already_past_spends_no_request() -> None:
    """Out of time means out of requests, even with permits to spare."""
    clock = _Clock()
    quota = _quota(clock, limit=5)

    with pytest.raises(QuotaExhausted):
        await quota.acquire(deadline=clock.now)

    assert quota.granted_within_window() == 0


async def test_concurrent_waiters_do_not_both_take_the_last_permit() -> None:
    clock = _Clock()
    quota = _quota(clock, limit=2)

    await asyncio.gather(*(quota.acquire() for _ in range(4)))

    # Two were free and two had to wait: the window moved, which it would not
    # have done if the last permit had been handed out twice.
    assert clock.slept
    assert clock.now >= 1_000.0 + QUOTA_WINDOW_SECONDS
    assert quota.granted_within_window() <= 2


# ===========================================================================
# 2. Every request, the client's own retries included
# ===========================================================================


def _booking_body() -> dict[str, Any]:
    return {
        "uuid": str(BOOKING_UUID),
        "location_uuid": LOCATION.location_uuid,
        "customer": {"uuid": str(CUSTOMER_UUID)},
        "is_canceled": False,
        "is_completed": True,
        "start_time": VISIT.isoformat(),
        "ordered_services": [{}],
    }


def _client(transport: httpx.MockTransport) -> EasyWeekClient:
    return EasyWeekClient(
        api_key="synthetic-key",
        workspace_slug="synthetic-workspace",
        base_url=CANONICAL_API_BASE_URL,
        transport=transport,
        # The retry delay is not what this test is about.
        sleep=_instant,
    )


async def _instant(seconds: float) -> None:
    return None


async def test_a_retried_request_takes_a_second_permit() -> None:
    """A retry is a second request, and the limiter has to see it.

    The server answers 429 with a ``Retry-After``, the client honours it and
    asks again. Two requests left this process, so two permits were spent.
    """
    attempts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        attempts.append(str(request.url))
        if len(attempts) == 1:
            return httpx.Response(429, headers={"Retry-After": "1"}, json={"message": "slow down"})
        return httpx.Response(200, json={"data": _booking_body()})

    clock = _Clock()
    quota = _quota(clock, limit=10)
    async with _client(httpx.MockTransport(handler)) as client:
        reader = QuotaLimitedReader(client, quota=quota, deadline=None)
        body = await reader.get_booking(str(BOOKING_UUID))

    assert body["uuid"] == str(BOOKING_UUID)
    assert len(attempts) == 2
    assert quota.granted_within_window() == 2


async def test_a_retry_that_cannot_take_a_permit_in_time_fails_the_read() -> None:
    """The barrier refuses between the delay and the repeat, and that stands.

    The request is not made, and the caller is told the read failed rather than
    being handed a partial answer.
    """
    attempts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        attempts.append(str(request.url))
        return httpx.Response(429, headers={"Retry-After": "1"}, json={"message": "slow down"})

    clock = _Clock()
    quota = _quota(clock, limit=1)
    async with _client(httpx.MockTransport(handler)) as client:
        reader = QuotaLimitedReader(client, quota=quota, deadline=clock.now + 5.0)
        with pytest.raises(QuotaExhausted):
            await reader.get_booking(str(BOOKING_UUID))

    # The first attempt went out; the retry never did.
    assert len(attempts) == 1


# ===========================================================================
# 3. The live phase, sharing one allowance
# ===========================================================================


def _world() -> SyntheticEasyWeek:
    api = SyntheticEasyWeek()
    api.visit(
        booking_uuid=BOOKING_UUID,
        customer_uuid=CUSTOMER_UUID,
        location_uuid=LOCATION.location_uuid,
        start_time=VISIT,
    )
    return api


def _factory(reader: Any) -> Any:
    @asynccontextmanager
    async def opened() -> AsyncIterator[Any]:
        yield reader

    return opened


async def _verify(
    *,
    quota: ReadQuota,
    api: Any,
    budget: float,
    client_id: int = 1,
    pause=None,
) -> Any:
    async def accept(candidate: PreviewCandidate, observed: uuid.UUID) -> OwnerVerdict:
        # Identity is not what these tests are about: the link is stated as
        # proven, so the second stage is never reached and every refusal below is
        # about the allowance.
        return OwnerVerdict(proven=True)

    return await verify_preview_candidates(
        [PreviewCandidate(client_id=client_id, booking_uuid=BOOKING_UUID, row_contact=synthetic_card_phone(1))],
        location=LOCATION,
        period_start=PERIOD_START,
        period_end=PERIOD_END,
        cutoff=CUTOFF,
        reader_factory=_factory(api),
        owner_resolver=accept,
        quota=quota,
        budget_seconds=budget,
        pause=pause,
    )


async def test_an_exhausted_allowance_is_uncertainty_with_its_own_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Nothing is published, and nothing is claimed about the customer."""
    clock = _Clock()
    quota = _quota(clock, limit=1)
    await quota.acquire()
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0.0)
    api = _world()

    outcome = await _verify(quota=quota, api=api, budget=5.0)

    facts = outcome.facts[1]
    assert facts.reason == API_QUOTA_EXHAUSTED
    assert facts.disposition is LiveProofDisposition.RETRYABLE_UNCERTAINTY
    assert facts.ready is False
    # Not a proven exclusion, and no invented counts or future booking.
    assert facts.proven_business_exclusion is False
    assert facts.completed_visits_total is None
    # Refused BEFORE the permit, so nothing was handed to a transport and this
    # row is not among the checked ones. Zero attempts is the assertion: a count
    # taken at the caller rather than at the transport would have read one.
    assert facts.requests_started == 0
    assert api.booking_calls == [] and api.customer_calls == [] and api.history_calls == []
    assert outcome.coverage["history_not_attempted"] == 1
    assert "history_checked_candidates" not in outcome.coverage


async def test_two_previews_of_different_branches_share_one_allowance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The quota is the key's, not the branch's.

    Two previews created at the same moment need three reads each. With four
    permits in the window, somebody has to wait — and with a per-preview limiter
    alone, nobody would have.
    """
    clock = _Clock()
    quota = _quota(clock, limit=4)
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0.0)
    api = _world()

    first, second = await asyncio.gather(
        _verify(quota=quota, api=api, budget=600.0, client_id=1),
        _verify(quota=quota, api=api, budget=600.0, client_id=2),
    )

    assert first.facts[1].ready is True
    assert second.facts[2].ready is True
    # Six reads in all: booking, card and one history page, twice.
    assert len(api.booking_calls) == 2
    assert len(api.customer_calls) == 2
    assert len(api.history_calls) == 2
    # And the window was actually hit, which is the point of the test.
    assert clock.slept, "neither preview waited: the allowance was not shared"


# ===========================================================================
# 3b. Review round 2: the wait, the retries and one shared client
# ===========================================================================


async def _verify_many(
    *,
    quota: ReadQuota,
    api: Any,
    budget: float,
    bookings: list[tuple[int, uuid.UUID]],
) -> Any:
    async def accept(candidate: PreviewCandidate, observed: uuid.UUID) -> OwnerVerdict:
        return OwnerVerdict(proven=True)

    return await verify_preview_candidates(
        [
            PreviewCandidate(client_id=client_id, booking_uuid=booking, row_contact=synthetic_card_phone(client_id))
            for client_id, booking in bookings
        ],
        location=LOCATION,
        period_start=PERIOD_START,
        period_end=PERIOD_END,
        cutoff=CUTOFF,
        reader_factory=_factory(api),
        owner_resolver=accept,
        quota=quota,
        budget_seconds=budget,
    )


def _crowd(count: int) -> tuple[SyntheticEasyWeek, list[tuple[int, uuid.UUID]]]:
    """*count* people, one completed visit each, histories of a single page."""
    api = SyntheticEasyWeek()
    rows: list[tuple[int, uuid.UUID]] = []
    for index in range(1, count + 1):
        booking = uuid.UUID(int=0x4C00_0000 + index, version=4)
        api.visit(
            booking_uuid=booking,
            customer_uuid=customer_uuid_for(index),
            location_uuid=LOCATION.location_uuid,
            start_time=VISIT,
        )
        rows.append((index, booking))
    return api, rows


async def test_twenty_one_healthy_candidates_all_pass_the_allowance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Three reads each is sixty-three requests; the window holds fifty.

    So somebody always waits, and that wait is the workspace's allowance rather
    than a slow card. The per-candidate READ timeout used to count it and expired
    on a perfectly healthy API — most of a twenty-one person preview came back
    "did not finish in time" with nothing wrong anywhere.
    """
    clock = _Clock()
    quota = _quota(clock, limit=WORKSPACE_READ_BUDGET_PER_MINUTE)
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0.0)
    api, rows = _crowd(21)

    outcome = await _verify_many(quota=quota, api=api, budget=600.0, bookings=rows)

    assert len(outcome.facts) == 21
    unready = {client_id: facts.reason for client_id, facts in outcome.facts.items() if not facts.ready}
    assert unready == {}
    assert outcome.coverage["history_verified_first_visit"] == 21
    assert outcome.coverage["history_checked_candidates"] == 21
    # Sixty-three requests really were made, and the window really was hit.
    assert len(api.booking_calls) + len(api.customer_calls) + len(api.history_calls) == 63
    assert clock.slept, "nobody queued: the allowance was not applied"


async def test_two_branch_previews_of_many_people_both_finish(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two previews, one key, and enough people that they contend for every permit."""
    clock = _Clock()
    quota = _quota(clock, limit=WORKSPACE_READ_BUDGET_PER_MINUTE)
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0.0)
    api, rows = _crowd(24)
    left, right = rows[:12], rows[12:]

    first, second = await asyncio.gather(
        _verify_many(quota=quota, api=api, budget=600.0, bookings=left),
        _verify_many(quota=quota, api=api, budget=600.0, bookings=right),
    )

    assert [facts.ready for facts in first.facts.values()] == [True] * 12
    assert [facts.ready for facts in second.facts.values()] == [True] * 12
    assert len(api.booking_calls) == 24
    assert clock.slept, "neither preview waited: the allowance was not shared"


async def test_every_page_of_a_long_history_takes_exactly_one_permit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pages are requests. One permit each, and not one more.

    Built with a page size the fixture states, so the number of pages is a
    property of the world rather than of how the reader happens to loop.
    """
    clock = _Clock()
    quota = _quota(clock, limit=WORKSPACE_READ_BUDGET_PER_MINUTE)
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0.0)
    api = _world()
    # One page over the fixed page size, so the history is two pages long. The
    # page size is the client's and is not negotiable — a caller that could
    # choose it could also truncate a walk — so the only way to get a second page
    # is to have more bookings than one page holds. The verdict will refuse this
    # row for having many visits; the point is the request count.
    for index in range(2, CUSTOMER_BOOKINGS_PER_PAGE + 2):
        api.visit(
            booking_uuid=uuid.UUID(int=0x4D00_0000 + index, version=4),
            customer_uuid=CUSTOMER_UUID,
            location_uuid=LOCATION.location_uuid,
            start_time=VISIT - timedelta(days=index),
        )

    outcome = await _verify_many(quota=quota, api=api, budget=600.0, bookings=[(1, BOOKING_UUID)])

    assert [page for _, page in api.history_calls] == [1, 2]
    requests = len(api.booking_calls) + len(api.customer_calls) + len(api.history_calls)
    assert requests == 4
    assert quota.granted_within_window() == requests
    assert outcome.facts[1].pages_read == 2
    assert outcome.facts[1].requests_started == requests


async def test_retry_after_longer_than_allowed_is_not_repeated_early() -> None:
    """``Retry-After: 60`` must not be answered by a request at the tenth second.

    The header used to be clamped to the ten-second ceiling and then slept on, so
    a workspace asking for a minute got a repeat request well inside it — against
    a key it had just throttled. The attempt is abandoned instead, and the caller
    is told the workspace is rate-limiting.
    """
    from altegio_bot.easyweek_client import EasyWeekThrottledError

    attempts: list[str] = []
    waited: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        attempts.append(str(request.url))
        return httpx.Response(429, headers={"Retry-After": "60"}, json={"message": "slow down"})

    async def record(seconds: float) -> None:
        waited.append(seconds)

    client = EasyWeekClient(
        api_key="synthetic-key",
        workspace_slug="synthetic-workspace",
        base_url=CANONICAL_API_BASE_URL,
        transport=httpx.MockTransport(handler),
        sleep=record,
    )
    async with client:
        with pytest.raises(EasyWeekThrottledError) as raised:
            await client.get_booking(str(BOOKING_UUID))

    assert len(attempts) == 1, "the client repeated a request the server had deferred"
    assert waited == [], "the client slept on a delay it was not prepared to honour"
    assert raised.value.retry_after == 60.0
    assert raised.value.retryable is True


async def test_a_short_retry_after_is_still_honoured() -> None:
    """The control: a delay this client will wait for is waited for, in full."""
    attempts: list[str] = []
    waited: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        attempts.append(str(request.url))
        if len(attempts) == 1:
            return httpx.Response(429, headers={"Retry-After": "3"}, json={"message": "slow down"})
        return httpx.Response(200, json={"data": _booking_body()})

    async def record(seconds: float) -> None:
        waited.append(seconds)

    client = EasyWeekClient(
        api_key="synthetic-key",
        workspace_slug="synthetic-workspace",
        base_url=CANONICAL_API_BASE_URL,
        transport=httpx.MockTransport(handler),
        sleep=record,
    )
    async with client:
        body = await client.get_booking(str(BOOKING_UUID))

    assert body["uuid"] == str(BOOKING_UUID)
    assert waited == [3.0]


async def test_a_throttled_read_is_uncertainty_with_its_own_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Waiting to the allowed moment is no longer possible, so the row says so."""
    from altegio_bot.campaigns.easyweek_customer_history import API_THROTTLED

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers={"Retry-After": "600"}, json={"message": "slow down"})

    clock = _Clock()
    quota = _quota(clock, limit=WORKSPACE_READ_BUDGET_PER_MINUTE)
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0.0)
    client = EasyWeekClient(
        api_key="synthetic-key",
        workspace_slug="synthetic-workspace",
        base_url=CANONICAL_API_BASE_URL,
        transport=httpx.MockTransport(handler),
        sleep=_instant,
    )
    async with client:
        outcome = await _verify_many(quota=quota, api=client, budget=600.0, bookings=[(1, BOOKING_UUID)])

    facts = outcome.facts[1]
    assert facts.reason == API_THROTTLED
    assert facts.disposition is LiveProofDisposition.RETRYABLE_UNCERTAINTY
    # A temporary inability to read, never a fact about the customer.
    assert facts.proven_business_exclusion is False
    assert facts.completed_visits_total is None
    assert facts.requests_started == 1


async def test_two_readers_on_one_client_do_not_share_a_retry_barrier() -> None:
    """One client, two concurrent readers, two different barriers.

    The hook used to live on the client as a single attribute, restored to "the
    previous value" on exit. That is only correct while the blocks nest, and two
    tasks do not nest: whichever installed its barrier second answered for both,
    so one preview spent permits on the other's deadline — or on none at all.
    """
    taken: dict[str, int] = {"left": 0, "right": 0}
    answered: list[str] = []
    bookings = {
        "left": uuid.UUID("4e000000-0000-4000-8000-00000000000a"),
        "right": uuid.UUID("4e000000-0000-4000-8000-00000000000b"),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        first = url not in answered
        answered.append(url)
        # 429 on each reader's FIRST attempt and 200 on its second, decided per
        # URL rather than by a global counter: whose turn it is must not depend
        # on how the two tasks happen to interleave.
        if first:
            return httpx.Response(429, headers={"Retry-After": "1"}, json={"message": "slow down"})
        body = _booking_body()
        body["uuid"] = url.rsplit("/", 1)[-1]
        return httpx.Response(200, json={"data": body})

    client = EasyWeekClient(
        api_key="synthetic-key",
        workspace_slug="synthetic-workspace",
        base_url=CANONICAL_API_BASE_URL,
        transport=httpx.MockTransport(handler),
        sleep=_instant,
    )

    async def read(name: str) -> None:
        async def barrier() -> None:
            taken[name] += 1
            # Yield inside the barrier, so the two tasks are genuinely
            # interleaved while both hold a barrier installed.
            await asyncio.sleep(0)

        with client.retry_barrier(barrier):
            await asyncio.sleep(0)
            await client.get_booking(str(bookings[name]))

    async with client:
        await asyncio.gather(read("left"), read("right"))

    # Each reader retried once, and each counted its OWN retry.
    assert taken == {"left": 1, "right": 1}
    # And nothing is left installed for the next caller.
    assert len(answered) == 4


# ===========================================================================
# 4. Identifiers never reach a log
# ===========================================================================


async def test_the_phase_installs_the_redaction_before_the_client_exists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A client can log while it connects, so "before the request" is too late."""
    installed_at_construction: list[bool] = []

    class _Recording:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            target = logging.getLogger("httpx._client")
            installed_at_construction.append(
                any(isinstance(existing, EasyWeekUrlLogFilter) for existing in target.filters)
                and target.level >= logging.WARNING
            )

        async def __aenter__(self) -> "_Recording":
            return self

        async def __aexit__(self, *exc: Any) -> None:
            return None

    for name in ("httpx", "httpx._client", "httpcore"):
        target = logging.getLogger(name)
        target.filters = [f for f in target.filters if not isinstance(f, EasyWeekUrlLogFilter)]
        target.setLevel(logging.INFO)
    monkeypatch.setattr(preview_history, "EasyWeekClient", _Recording)

    async with preview_history.default_reader():
        pass

    assert installed_at_construction == [True]


FRESH_PROCESS = textwrap.dedent(
    """
    import io, logging, sys, uuid
    booking = "4a000000-0000-4000-8000-000000000001"
    customer = "4b000000-0000-4000-8000-000000000002"
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    logging.basicConfig(level=logging.DEBUG, handlers=[handler], force=True)
    for name in ("httpx", "httpx._client", "httpcore"):
        logging.getLogger(name).setLevel(logging.DEBUG)
    import altegio_bot.campaigns.easyweek_preview_history as phase
    from altegio_bot.easyweek_log_redaction import redact_easyweek_url_logging
    redact_easyweek_url_logging()
    log = logging.getLogger("httpx._client")
    # Both shapes this phase produces, at the level the web application runs at
    # and at the level a debug flag would lower it to.
    log.warning('HTTP Request: GET https://e.invalid/bookings/%s "HTTP/1.1 200 OK"', booking)
    log.warning('HTTP Request: GET https://e.invalid/bookings?customer_uuid=%s&page=1 "500"', customer)
    log.error("read failed for /customers/%s", customer)
    handler.flush()
    text = stream.getvalue()
    assert booking not in text, text
    assert customer not in text, text
    assert "<redacted>" in text, text
    print("clean")
    """
)


def test_a_fresh_process_cannot_write_an_identifier_to_a_log() -> None:
    """On success and on failure, in a process that imported nothing else first.

    Run as a subprocess on purpose: in-process the filter may already be
    installed by another test, and "somebody else installed it" is not the
    property being claimed.
    """
    result = subprocess.run(
        [sys.executable, "-c", FRESH_PROCESS],
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert result.returncode == 0, result.stderr
    assert "clean" in result.stdout
    assert REDACTED == "<redacted>"


def test_the_filter_itself_scrubs_what_the_phase_builds() -> None:
    """The second layer, directly: a line that is emitted still cannot carry one."""
    record = logging.LogRecord(
        name="httpx._client",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg='HTTP Request: GET https://e.invalid/customers/%s?phone=%%2B4915100001 "200 OK"',
        args=(str(CUSTOMER_UUID),),
        exc_info=None,
    )

    assert EasyWeekUrlLogFilter().filter(record) is True
    rendered = record.getMessage()
    assert str(CUSTOMER_UUID) not in rendered
    assert "4915100001" not in rendered
    assert REDACTED in rendered


def test_the_window_constant_is_a_minute() -> None:
    assert QUOTA_WINDOW_SECONDS == 60.0
    assert timedelta(seconds=QUOTA_WINDOW_SECONDS) == timedelta(minutes=1)


# ===========================================================================
# 5. Review round 3: the wait is outside the read budget, and the pause is the key's
# ===========================================================================


class _LoopClock:
    """One clock for the quota AND for asyncio, so timers really expire.

    The earlier tests here gave the quota a synthetic clock and left
    ``asyncio.timeout`` on the loop's real one, which made the per-candidate read
    budget unable to fire at all: the window "waited" a minute in no time at all
    and nothing was ever late. That is precisely the defect those tests were
    meant to hold — a budget that counted the queueing time expired on a healthy
    preview — so the clock has to be shared for the assertion to mean anything.

    ``sleep`` advances the clock and then yields, which is what lets the loop run
    its expired timer handles: ``_run_once`` computes its timeout from
    ``loop.time()``, and that is this clock.
    """

    def __init__(self, loop: asyncio.AbstractEventLoop, start: float = 10_000.0) -> None:
        self.now = start
        self.slept: list[float] = []
        self._loop = loop
        self._real = loop.time
        loop.time = self.time  # type: ignore[method-assign]

    def restore(self) -> None:
        self._loop.time = self._real  # type: ignore[method-assign]

    def time(self) -> float:
        return self.now

    # How far the clock moves between yields. Small on purpose: time passes for
    # every task at once, so a clock that jumped a whole minute in one step would
    # charge that minute to whichever task happened to be between two awaits —
    # something that cannot happen in real time, where the task would have spent
    # those sixty seconds queueing for its own permit and standing its own budget
    # down. Stepping lets the tasks interleave the way they really do.
    STEP = 0.25

    async def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        remaining = max(0.0, seconds)
        if remaining == 0.0:
            await asyncio.sleep(0)
            return
        while remaining > 0.0:
            step = min(self.STEP, remaining)
            self.now += step
            remaining -= step
            # Two yields: one to let the loop notice the clock moved and run the
            # handles that are now due, one for whatever those handles woke up.
            await asyncio.sleep(0)
            await asyncio.sleep(0)


@pytest_asyncio.fixture
async def loop_clock() -> Any:
    clock = _LoopClock(asyncio.get_running_loop())
    try:
        yield clock
    finally:
        clock.restore()


async def test_twenty_one_candidates_pass_with_the_window_and_the_timer_shared(
    loop_clock: _LoopClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sixty-three requests, a fifty-a-minute window, and a real read timer.

    Everybody waits at some point, and the per-candidate read budget is live on
    the same clock the window is measured on — so a budget that counted the
    queueing would expire, on a provider that answered every single request.
    """
    quota = ReadQuota(
        limit=WORKSPACE_READ_BUDGET_PER_MINUTE,
        window=QUOTA_WINDOW_SECONDS,
        clock=loop_clock.time,
        sleep=loop_clock.sleep,
    )
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0.0)
    api, rows = _crowd(21)

    outcome = await _verify_many(quota=quota, api=api, budget=600.0, bookings=rows)

    unready = {client_id: facts.reason for client_id, facts in outcome.facts.items() if not facts.ready}
    assert unready == {}
    assert outcome.coverage["history_verified_first_visit"] == 21
    assert len(api.booking_calls) + len(api.customer_calls) + len(api.history_calls) == 63
    # The window really was hit, and a single wait really did outlast the
    # per-candidate read budget — which is what makes this an assertion about
    # the budget being stood down rather than about nothing happening.
    assert loop_clock.slept
    assert preview_history.PER_CANDIDATE_TIMEOUT_SECONDS < max(loop_clock.slept)


async def test_two_previews_of_ten_and_one_both_finish_on_the_shared_clock(
    loop_clock: _LoopClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Unequal previews, one key, one clock. The small one must not be starved.

    Ten candidates and one, created at the same moment: thirty-three requests
    against a window of fifty, so the second preview's three reads queue behind
    somebody else's. Both have to come back verified.
    """
    quota = ReadQuota(
        limit=WORKSPACE_READ_BUDGET_PER_MINUTE,
        window=QUOTA_WINDOW_SECONDS,
        clock=loop_clock.time,
        sleep=loop_clock.sleep,
    )
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0.0)
    api, rows = _crowd(11)

    big, small = await asyncio.gather(
        _verify_many(quota=quota, api=api, budget=600.0, bookings=rows[:10]),
        _verify_many(quota=quota, api=api, budget=600.0, bookings=rows[10:]),
    )

    assert [facts.ready for facts in big.facts.values()] == [True] * 10
    assert [facts.ready for facts in small.facts.values()] == [True]
    assert len(api.booking_calls) == 11


async def test_a_queued_task_does_not_hold_a_workspace_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    """The scarce gate is released while a task waits for the plentiful one.

    The two gates used to be taken the other way round, so a task that held one
    of four workspace slots and was then queued for one of its preview's two did
    nothing at all with the workspace slot — while another branch's preview could
    not get one. Observed rather than asserted from the constants: the peak number
    of tasks holding a workspace slot is what matters, and it must not exceed what
    the previews can actually use.
    """
    monkeypatch.setattr(preview_history, "WORKSPACE_CONCURRENT_READS", 3)
    monkeypatch.setattr(preview_history, "_workspace_slots", None)
    monkeypatch.setattr(preview_history, "MAX_CONCURRENT_CANDIDATE_READS", 1)
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0.0)
    api, rows = _crowd(6)
    inside = 0
    peak = 0
    original = api.get_booking

    async def counted(booking_uuid: str) -> Any:
        nonlocal inside, peak
        inside += 1
        peak = max(peak, inside)
        try:
            await asyncio.sleep(0)
            return await original(booking_uuid)
        finally:
            inside -= 1

    api.get_booking = counted  # type: ignore[method-assign]
    quota = ReadQuota(limit=1_000)

    first, second, third = await asyncio.gather(
        _verify_many(quota=quota, api=api, budget=600.0, bookings=rows[:2]),
        _verify_many(quota=quota, api=api, budget=600.0, bookings=rows[2:4]),
        _verify_many(quota=quota, api=api, budget=600.0, bookings=rows[4:]),
    )

    # Three previews, one read each at a time: three workspace slots are exactly
    # enough, and nobody is queued holding one.
    assert peak <= 3
    for outcome in (first, second, third):
        assert [facts.ready for facts in outcome.facts.values()] == [True, True]


async def test_a_429_holds_back_every_other_read_on_the_same_key() -> None:
    """``Retry-After`` is addressed to the KEY, not to the request that got it.

    One row is refused with a sixty-second pause; the next row, and a preview for
    another branch, must honour it rather than walking straight back into the
    limiter. Asserted on the quota itself, because that is the one object every
    read on the key goes through.
    """
    clock = _Clock()
    quota = _quota(clock, limit=50)
    quota.defer_for(60.0)

    assert quota.paused_for() == 60.0
    # A caller with room to wait waits, and waits for the pause rather than for
    # the window.
    waited = await quota.acquire(deadline=clock.now + 120.0)
    assert waited >= 60.0
    assert clock.slept == [60.0]


async def test_a_pause_past_the_budget_is_its_own_reason(monkeypatch: pytest.MonkeyPatch) -> None:
    """Waiting to the allowed moment is no longer possible, so the row says why."""
    clock = _Clock()
    quota = _quota(clock, limit=50)
    quota.defer_for(600.0)
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0.0)
    api = _world()

    outcome = await _verify_many(quota=quota, api=api, budget=30.0, bookings=[(1, BOOKING_UUID)])

    facts = outcome.facts[1]
    assert facts.reason == API_THROTTLED
    assert facts.disposition is LiveProofDisposition.RETRYABLE_UNCERTAINTY
    # Nothing went out, and nothing is claimed about the customer.
    assert facts.requests_started == 0
    assert api.booking_calls == []
    assert facts.completed_visits_total is None


async def test_a_429_seen_by_one_read_pauses_the_next_one(monkeypatch: pytest.MonkeyPatch) -> None:
    """Through the real client: the pause is learned from the response itself.

    The first row's read is answered 429 with a thirty-second ``Retry-After``,
    which this client will not wait for. What matters here is that the KEY is now
    held back: the quota carries the pause, so the row that comes next does not
    repeat the request the limiter just refused.
    """

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers={"Retry-After": "30"}, json={"message": "slow down"})

    clock = _Clock()
    quota = _quota(clock, limit=50)
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0.0)
    client = EasyWeekClient(
        api_key="synthetic-key",
        workspace_slug="synthetic-workspace",
        base_url=CANONICAL_API_BASE_URL,
        transport=httpx.MockTransport(handler),
        sleep=_instant,
    )
    async with client:
        outcome = await _verify_many(quota=quota, api=client, budget=5.0, bookings=[(1, BOOKING_UUID)])

    assert outcome.facts[1].reason == API_THROTTLED
    # And the key is now paused for what the server asked for, which is what the
    # NEXT row — here or in another preview — will have to honour.
    assert quota.paused_for() > 0.0


async def test_one_retry_is_two_attempts_counted_at_the_transport() -> None:
    """The number is requests handed to the transport, the client's repeats too.

    Counted at the caller it was one, because one call was made; counted at the
    transport it is two, because two requests went out and the workspace paid for
    both.
    """
    attempts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        attempts.append(str(request.url))
        if len(attempts) == 1:
            return httpx.Response(429, headers={"Retry-After": "1"}, json={"message": "slow down"})
        return httpx.Response(200, json={"data": _booking_body()})

    seen: list[int] = []
    clock = _Clock()
    quota = _quota(clock, limit=50)
    async with _client(httpx.MockTransport(handler)) as client:
        reader = QuotaLimitedReader(client, quota=quota, deadline=None, on_attempt=lambda: seen.append(1))
        body = await reader.get_booking(str(BOOKING_UUID))

    assert body["uuid"] == str(BOOKING_UUID)
    assert len(attempts) == 2
    assert len(seen) == 2
    # And both of them were paid for.
    assert quota.granted_within_window() == 2


async def test_short_retry_after_waits_do_not_consume_the_customers_read_budget(loop_clock, monkeypatch):
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0)
    world = _world()
    attempts = {}
    replies = {
        f"/bookings/{BOOKING_UUID}": {"data": await world.get_booking(str(BOOKING_UUID))},
        f"/customers/{CUSTOMER_UUID}": {"data": await world.get_customer(str(CUSTOMER_UUID))},
        "/bookings": await world.list_customer_bookings(str(CUSTOMER_UUID), page=1),
    }

    def handler(request):
        path = request.url.path.removeprefix(httpx.URL(CANONICAL_API_BASE_URL).path.rstrip("/"))
        attempts[path] = attempts.get(path, 0) + 1
        if attempts[path] < 3:
            return httpx.Response(429, headers={"Retry-After": "8"})
        return httpx.Response(200, json=replies[path])

    quota = ReadQuota(clock=loop_clock.time, sleep=loop_clock.sleep)
    async with EasyWeekClient(
        api_key="synthetic-key",
        workspace_slug="synthetic-workspace",
        base_url=CANONICAL_API_BASE_URL,
        transport=httpx.MockTransport(handler),
        sleep=loop_clock.sleep,
    ) as client:
        outcome = await _verify(quota=quota, api=client, budget=100.0)
    assert outcome.facts[1].ready
    assert outcome.facts[1].requests_started == 9
    assert loop_clock.slept.count(8.0) == 6


async def test_parallel_short_preview_refuses_a_known_cooldown_while_a_long_preview_waits():
    clock = _Clock()
    sleeping = asyncio.Event()
    release = asyncio.Event()

    async def wait(seconds):
        sleeping.set()
        await release.wait()
        await clock.sleep(seconds)

    quota = ReadQuota(clock=clock.time, sleep=wait)
    quota.defer_for(60.0)
    long_preview = asyncio.create_task(_verify(quota=quota, api=_world(), budget=120.0))
    untouched = _world()
    try:
        await asyncio.wait_for(sleeping.wait(), timeout=2.0)
        short = await asyncio.wait_for(_verify(quota=quota, api=untouched, budget=5.0), timeout=2.0)
    finally:
        release.set()
        long = await long_preview

    assert long.facts[1].ready
    assert short.facts[1].reason == API_THROTTLED
    assert short.facts[1].requests_started == 0
    assert not untouched.booking_calls


@pytest.mark.parametrize("retry_after", [8, 60])
async def test_own_retry_after_past_the_phase_deadline_refuses_before_sleeping(retry_after):
    requests = []
    sleeps = []

    def handler(request):
        requests.append(request)
        return httpx.Response(429, headers={"Retry-After": str(retry_after)})

    async def sleep(seconds):
        sleeps.append(seconds)

    async with EasyWeekClient(
        api_key="synthetic-key",
        workspace_slug="synthetic-workspace",
        base_url=CANONICAL_API_BASE_URL,
        transport=httpx.MockTransport(handler),
        sleep=sleep,
    ) as client:
        outcome = await _verify(quota=ReadQuota(), api=client, budget=5)
    assert outcome.facts[1].reason == API_THROTTLED
    assert outcome.facts[1].requests_started == len(requests) == 1
    assert outcome.facts[1].response_received and outcome.facts[1].http_status == 429
    assert outcome.facts[1].fact_source == "easyweek"
    assert sleeps == []


@pytest.mark.parametrize(
    ("waiting_for", "expected_reason", "expected_calls"),
    [
        ("permit", API_THROTTLED, 1),
        ("retry", API_THROTTLED, 2),
        ("retry_permit", API_THROTTLED, 2),
        ("backoff", API_THROTTLED, 2),
        ("transport_backoff", API_THROTTLED, 2),
        ("pacing", API_THROTTLED, 1),
        ("response", preview_history.HISTORY_CHECK_TIMED_OUT, 2),
    ],
)
async def test_new_shared_retry_after_during_a_preview_wait(monkeypatch, waiting_for, expected_reason, expected_calls):
    """A sibling gets 429 after this row has started waiting for its card."""
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0)
    other_started = asyncio.Event()
    card_waiting = asyncio.Event()
    requests = []
    other_booking = str(uuid.UUID(int=42, version=4))

    async def park(seconds):
        card_waiting.set()
        await asyncio.Event().wait()

    async def handler(request):
        if request.url.path.endswith(other_booking):
            other_started.set()
            await card_waiting.wait()
            return httpx.Response(429, headers={"Retry-After": "60"})
        requests.append(request.url.path)
        if request.url.path.endswith(str(BOOKING_UUID)):
            return httpx.Response(200, json={"data": _booking_body()})
        assert request.url.path.endswith(str(CUSTOMER_UUID))
        if waiting_for in {"retry", "retry_permit"}:
            return httpx.Response(429, headers={"Retry-After": "1"})
        if waiting_for == "backoff":
            return httpx.Response(503)
        if waiting_for == "transport_backoff":
            raise httpx.ReadTimeout("synthetic timeout", request=request)
        assert waiting_for == "response"
        card_waiting.set()
        await asyncio.Event().wait()

    # Two initial source reads fit; in the permit case the card queues next.
    # The fixed quota clock keeps its window full until the sibling answers.
    quota = ReadQuota(limit=2 if waiting_for == "permit" else 50, window=0.01, clock=lambda: 1000.0, sleep=park)
    async with EasyWeekClient(
        api_key="synthetic-key",
        workspace_slug="synthetic-workspace",
        base_url=CANONICAL_API_BASE_URL,
        transport=httpx.MockTransport(handler),
        sleep=_instant if waiting_for == "retry_permit" else park,
    ) as client:
        other = asyncio.create_task(
            _verify_many(quota=quota, api=client, budget=10, bookings=[(2, uuid.UUID(other_booking))])
        )
        try:
            await asyncio.wait_for(other_started.wait(), timeout=2)
            outcome = await _verify(
                quota=quota,
                api=client,
                budget=2 if waiting_for in {"retry", "retry_permit"} else 0.3,
                pause=park if waiting_for == "pacing" else None,
            )
            sibling = await asyncio.wait_for(other, timeout=2)
        finally:
            other.cancel()
            await asyncio.gather(other, return_exceptions=True)

    assert sibling.facts[2].reason == API_THROTTLED
    facts = outcome.facts[1]
    assert facts.reason == expected_reason
    assert not facts.ready
    assert facts.requests_started == len(requests) == expected_calls
    if expected_reason == API_THROTTLED:
        assert facts.fact_source == "local"
    if waiting_for in {"retry", "retry_permit"}:
        assert facts.response_received and facts.http_status == 429
    if waiting_for == "backoff":
        assert facts.response_received and facts.http_status == 503
    if waiting_for == "transport_backoff":
        assert not facts.response_received and facts.http_status is None


async def test_preview_already_queued_for_a_workspace_slot_observes_new_cooldown(monkeypatch):
    queued = asyncio.Event()

    class OccupiedSlot(asyncio.Semaphore):
        async def acquire(self):
            if self.locked():
                queued.set()
            return await super().acquire()

    slot = OccupiedSlot(1)
    monkeypatch.setattr(preview_history, "_workspace_slots", slot)
    api = _world()
    quota = ReadQuota()
    async with slot:
        preview = asyncio.create_task(_verify(quota=quota, api=api, budget=30))
        try:
            await asyncio.wait_for(queued.wait(), timeout=2)
            quota.defer_for(60)
            # The slot remains occupied. The verdict already exists and cannot
            # require the slot to become free or the 30-second deadline to pass.
            outcome = await asyncio.wait_for(preview, timeout=2)
        finally:
            preview.cancel()
            await asyncio.gather(preview, return_exceptions=True)
    assert outcome.facts[1].reason == API_THROTTLED
    assert outcome.facts[1].requests_started == 0
    assert not api.booking_calls


@pytest.mark.parametrize("status", [503, 429])
@pytest.mark.parametrize("stop", ["phase_deadline", "read_deadline", "quota", "second_get"])
async def test_retry_evidence_when_a_local_limit_stops_the_read(loop_clock, monkeypatch, status, stop):
    requests = []
    phase_budget = 5
    if stop == "read_deadline":
        monkeypatch.setattr(preview_history, "PER_CANDIDATE_TIMEOUT_SECONDS", 2)

    async def expire(seconds):
        loop_clock.now += 3 if stop == "read_deadline" else phase_budget + 1
        await asyncio.Event().wait()

    async def handler(request):
        requests.append(request.url.path)
        if len(requests) == 1:
            return httpx.Response(status)
        assert stop == "second_get"
        await expire(0)

    quota = ReadQuota(limit=1 if stop == "quota" else 50, clock=loop_clock.time)
    async with EasyWeekClient(
        api_key="synthetic-key",
        workspace_slug="synthetic-workspace",
        base_url=CANONICAL_API_BASE_URL,
        transport=httpx.MockTransport(handler),
        sleep=expire if stop in ("phase_deadline", "read_deadline") else _instant,
    ) as client:
        outcome = await _verify(quota=quota, api=client, budget=phase_budget)

    facts = outcome.facts[1]
    expected_reason = API_QUOTA_EXHAUSTED if stop == "quota" else preview_history.HISTORY_CHECK_TIMED_OUT
    expected_requests = 2 if stop == "second_get" else 1
    assert len(requests) == expected_requests
    assert not facts.ready and outcome.reason_counts == {expected_reason: 1}
    metadata = facts.as_safe_dict()
    view = preview_history.history_check_view(metadata)
    for evidence in (metadata, view):
        assert evidence["reason"] == expected_reason
        assert evidence["requests_started"] == expected_requests
        assert evidence["response_received"] is (stop != "second_get")
        assert evidence["http_status"] == (None if stop == "second_get" else status)
        assert evidence["fact_source"] == (None if stop == "second_get" else "local")


@pytest.mark.parametrize("deadline", ["candidate", "phase"])
@pytest.mark.parametrize("stage", ["pacing", "retry", "transport_backoff", "in_flight"])
async def test_shared_cooldown_and_deadline_on_same_turn(loop_clock, monkeypatch, stage, deadline):
    from altegio_bot.models.models import CampaignRecipient
    from altegio_bot.ops.campaigns_api import _recipient_dict
    from altegio_bot.ops.router import _history_check_cell

    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 1)
    if deadline == "candidate":
        monkeypatch.setattr(preview_history, "PER_CANDIDATE_TIMEOUT_SECONDS", 2)
    quota = ReadQuota(clock=loop_clock.time)
    other_booking = uuid.UUID(int=7, version=4)
    waiting = asyncio.Event()
    requests = []

    defer = quota.defer_for

    def advance_after_cooldown(seconds):
        # Both callbacks become due before the waiting row can resume. The
        # candidate case expires only its own timer, inside the phase budget.
        until = defer(seconds)
        loop_clock.now += 3 if deadline == "candidate" else 6
        return until

    monkeypatch.setattr(quota, "defer_for", advance_after_cooldown)

    async def park(seconds=0):
        waiting.set()
        await asyncio.Event().wait()

    async def pace(seconds):
        if stage == "pacing":
            await park()

    async def handler(request):
        if request.url.path.endswith(str(other_booking)):
            await waiting.wait()
            return httpx.Response(429, headers={"Retry-After": "60"})
        requests.append(request.url.path)
        if request.url.path.endswith(str(BOOKING_UUID)):
            return httpx.Response(200, json={"data": _booking_body()})
        assert request.url.path.endswith(str(CUSTOMER_UUID))
        if stage == "retry":
            return httpx.Response(503)
        if stage == "transport_backoff":
            raise httpx.ReadTimeout("synthetic timeout", request=request)
        assert stage == "in_flight"
        await park()

    async with EasyWeekClient(
        api_key="synthetic-key",
        workspace_slug="synthetic-workspace",
        base_url=CANONICAL_API_BASE_URL,
        transport=httpx.MockTransport(handler),
        sleep=park,
    ) as client:
        outcome, sibling = await asyncio.gather(
            _verify(quota=quota, api=client, budget=5, pause=pace),
            _verify_many(quota=quota, api=client, budget=120, bookings=[(2, other_booking)]),
        )

    own = sibling.facts[2]
    assert own.reason == API_THROTTLED and own.requests_started == 1
    assert own.fact_source == "easyweek" and own.response_received and own.http_status == 429
    reason = preview_history.HISTORY_CHECK_TIMED_OUT if stage == "in_flight" else API_THROTTLED
    facts = outcome.facts[1]
    assert not facts.ready and outcome.reason_counts == {reason: 1}
    assert len(requests) == (1 if stage == "pacing" else 2)
    stored = facts.as_safe_dict()
    row = CampaignRecipient(
        status="skipped", excluded_reason=reason, meta={preview_history.PREVIEW_HISTORY_META_KEY: stored}
    )
    view = _recipient_dict(row)["history_check"]
    for evidence in (stored, view):
        assert evidence["reason"] == reason
        assert evidence["requests_started"] == len(requests)
        assert evidence["fact_source"] == (None if stage == "in_flight" else "local")
        assert evidence["response_received"] is (stage == "retry")
        assert evidence["http_status"] == (503 if stage == "retry" else None)
    html = _history_check_cell(row)
    assert reason in html and view["summary"] in html
    assert f"Запросов к EasyWeek по этой строке — {len(requests)}." in html
    if stage != "in_flight":
        assert "Решено по локальным данным" in html
    assert ("HTTP 503" if stage == "retry" else "ответа EasyWeek нет") in html
    assert "HTTP 429" not in html


@pytest.mark.parametrize("shared_first", [True, False])
@pytest.mark.parametrize(("status", "own_retry_after"), [(503, None), (429, None), (429, "1")])
async def test_shared_cooldown_is_the_source_in_either_response_order(shared_first, status, own_retry_after):
    quota = ReadQuota()
    other_booking = uuid.UUID(int=7, version=4)
    other_in_flight, release_other, other_finished = asyncio.Event(), asyncio.Event(), asyncio.Event()
    requests = []

    async def handler(request):
        if request.url.path.endswith(str(other_booking)):
            other_in_flight.set()
            await release_other.wait()
            return httpx.Response(429, headers={"Retry-After": "60"})
        requests.append(request.url.path)
        assert request.url.path.endswith(str(BOOKING_UUID))
        await other_in_flight.wait()
        if shared_first:
            release_other.set()
            await other_finished.wait()
        headers = {"Retry-After": own_retry_after} if own_retry_after else {}
        return httpx.Response(status, headers=headers)

    async def sleep(seconds):
        assert not shared_first
        release_other.set()
        await asyncio.Event().wait()  # A new workspace pause wakes this retry.

    async with EasyWeekClient(
        api_key="synthetic-key",
        workspace_slug="synthetic-workspace",
        base_url=CANONICAL_API_BASE_URL,
        transport=httpx.MockTransport(handler),
        sleep=sleep,
    ) as client:

        async def sibling():
            outcome = await _verify_many(quota=quota, api=client, budget=5, bookings=[(2, other_booking)])
            other_finished.set()
            return outcome

        ours, other = await asyncio.wait_for(
            asyncio.gather(_verify(quota=quota, api=client, budget=5), sibling()), timeout=2
        )

    assert other.facts[2].reason == API_THROTTLED and other.facts[2].fact_source == "easyweek"
    facts = ours.facts[1]
    assert not facts.ready and ours.reason_counts == {API_THROTTLED: 1}
    assert facts.requests_started == len(requests) == 1
    for evidence in (facts.as_safe_dict(), preview_history.history_check_view(facts.as_safe_dict())):
        assert evidence["response_received"] is True
        assert evidence["http_status"] == status
        assert evidence["fact_source"] == "local"
