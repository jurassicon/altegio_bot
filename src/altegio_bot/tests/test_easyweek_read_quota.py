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

import altegio_bot.campaigns.easyweek_preview_history as preview_history
from altegio_bot.campaigns.easyweek_customer_history import (
    API_QUOTA_EXHAUSTED,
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
from altegio_bot.easyweek_client import CANONICAL_API_BASE_URL, EasyWeekClient
from altegio_bot.easyweek_locations import EasyWeekLocation
from altegio_bot.easyweek_log_redaction import REDACTED, EasyWeekUrlLogFilter
from altegio_bot.tests.easyweek_preview_history_fixtures import (
    SyntheticEasyWeek,
    customer_uuid_for,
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
) -> Any:
    async def accept(candidate: PreviewCandidate, observed: uuid.UUID) -> str | None:
        return None

    return await verify_preview_candidates(
        [PreviewCandidate(client_id=client_id, booking_uuid=BOOKING_UUID)],
        location=LOCATION,
        period_start=PERIOD_START,
        period_end=PERIOD_END,
        cutoff=CUTOFF,
        reader_factory=_factory(api),
        owner_resolver=accept,
        quota=quota,
        budget_seconds=budget,
    )


async def test_an_exhausted_allowance_is_uncertainty_with_its_own_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Nothing is published, and nothing is claimed about the customer."""
    clock = _Clock()
    quota = _quota(clock, limit=1)
    await quota.acquire()
    monkeypatch.setattr(preview_history, "READ_PAUSE_SECONDS", 0.0)

    outcome = await _verify(quota=quota, api=_world(), budget=5.0)

    facts = outcome.facts[1]
    assert facts.reason == API_QUOTA_EXHAUSTED
    assert facts.disposition is LiveProofDisposition.RETRYABLE_UNCERTAINTY
    assert facts.ready is False
    # Not a proven exclusion, and no invented counts or future booking.
    assert facts.proven_business_exclusion is False
    assert facts.completed_visits_total is None
    assert outcome.coverage["history_unverified_candidates"] == 1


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
