"""The next provider GET has its own admission, even midway through a live proof."""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime

import httpx
import pytest
from sqlalchemy import select

from altegio_bot.campaigns.easyweek_voucher_delivery.delivery import DELIVERY_UNKNOWN, DeliveryOutcome
from altegio_bot.campaigns.easyweek_voucher_followup import identity as ids
from altegio_bot.campaigns.easyweek_voucher_followup import scheduled_dispatch as scheduler
from altegio_bot.campaigns.easyweek_voucher_followup.schedule import stop_schedule
from altegio_bot.easyweek_client import EasyWeekClient
from altegio_bot.models.models import EasyWeekVoucherFollowupSchedule as Schedule
from altegio_bot.models.models import EasyWeekVoucherFollowupScheduleItem as Position
from altegio_bot.models.models import EasyWeekVoucherFollowupSend as Send
from altegio_bot.scripts.clone_meta_templates_for_location import MetaTemplateClient
from altegio_bot.tests.easyweek_voucher_followup_fixtures import NOW, approved_meta_templates, person
from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import CountingSender
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize, reports, synthetic  # noqa: F401


def template_client(handler):
    return MetaTemplateClient(
        token="test",
        waba_id="synthetic",
        graph_url="https://graph.facebook.com",
        api_version="v19.0",
        timeout_seconds=1,
        transport=httpx.MockTransport(handler),
    )


@pytest.mark.parametrize("header", ["10800", "date", None, "0", "past-date", "invalid"])
async def test_template_503_only_pauses_other_recipients_with_a_valid_delay(session_maker, header):
    _, carrier, sender = await authorize(session_maker, slots=[{"state": "delivered"}, {"state": "delivered"}])
    positive_pause = header in ("10800", "date")
    if header == "date":
        header = format_datetime(datetime.now(UTC) + timedelta(hours=3), usegmt=True)
    elif header == "past-date":
        header = format_datetime(datetime.now(UTC) - timedelta(hours=1), usegmt=True)
    calls = []

    def unavailable(request):
        calls.append(request.method)
        return httpx.Response(503, headers={"Retry-After": header} if header else {})

    async with template_client(unavailable) as client:
        carrier.templates_obj = client
        for _ in range(2):
            assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    async with session_maker() as db:
        deadline = await db.scalar(select(Schedule.cooldown_until))
        rows = list(await db.scalars(select(Position).order_by(Position.id)))
    if positive_pause:
        assert calls == ["GET"]
        assert NOW + timedelta(hours=3, seconds=-2) <= deadline <= NOW + timedelta(hours=3)
        assert rows[1].reason_code == scheduler.PROVIDER_PAUSE
        assert all(row.next_check_at == deadline for row in rows)
    else:
        assert calls == ["GET", "GET"]
        assert deadline is None
        assert all(row.next_check_at == NOW + scheduler.RECHECK_INTERVAL for row in rows)
    assert sender.count == 0 and (await reports(session_maker))[1] == []


@pytest.mark.parametrize("boundary", ["card", "retry", "meta_page", "lookup_page", "expiry"])
async def test_inflight_read_finishes_without_starting_another_during_a_shared_pause(session_maker, boundary):
    _, first, _ = await authorize(session_maker)
    slot = {"state": "delivered", "index": 3}
    if boundary == "expiry":
        slot["attempted_at"] = NOW - timedelta(days=29) + timedelta(seconds=10)
    _, other, sender = await authorize(session_maker, slots=[slot], end=29 if boundary == "expiry" else 30)
    other.reader_obj.people = {1: 3}
    entered_post, release_post = asyncio.Event(), asyncio.Event()
    entered_read, release_read = asyncio.Event(), asyncio.Event()
    delay = 60
    calls = []

    class DelayedPost(CountingSender):
        async def send_voucher_template(self, **kwargs):
            entered_post.set()
            await release_post.wait()
            return DeliveryOutcome(outcome=DELIVERY_UNKNOWN, http_status=429, retry_after_seconds=delay)

    first.sender_obj = DelayedPost()
    who = person(3)
    card = {"uuid": who["customer_uuid"], "phone": who["phone"]}

    async def easyweek_response(request):
        path = request.url.path.rsplit("/", 1)[-1]
        calls.append(path)
        if path == "customers":
            if boundary != "meta_page" and not entered_read.is_set():
                entered_read.set()
                await release_read.wait()
                if boundary == "retry":
                    return httpx.Response(503)
                if boundary == "lookup_page":
                    return httpx.Response(
                        200, json={"data": [card], "meta": {"current_page": 1, "last_page": 2, "total": 2}}
                    )
            return httpx.Response(200, json={"data": [card], "meta": {"current_page": 1, "last_page": 1, "total": 1}})
        if path == who["customer_uuid"]:
            return httpx.Response(200, json={"data": card})
        assert path == "bookings"
        return httpx.Response(
            200, json={"data": [], "meta": {"current_page": 1, "last_page": 1, "per_page": 100, "total": 0}}
        )

    async def meta_response(request):
        calls.append("templates")
        if not entered_read.is_set():
            entered_read.set()
            await release_read.wait()
            return httpx.Response(200, json={"data": [], "paging": {"next": "next", "cursors": {"after": "two"}}})
        return httpx.Response(200, json={"data": approved_meta_templates()})

    async with (
        EasyWeekClient(
            api_key="synthetic", workspace_slug="synthetic", transport=httpx.MockTransport(easyweek_response)
        ) as reader,
        template_client(meta_response) as templates,
    ):
        other.reader_obj.list_customers = reader.list_customers
        other.reader_obj.get_customer = reader.get_customer
        other.reader_obj.list_customer_bookings = reader.list_customer_bookings
        if boundary == "meta_page":
            other.templates_obj = templates
        async with asyncio.timeout(20), asyncio.TaskGroup() as tasks:
            one = tasks.create_task(scheduler.run_due_once(session_maker, transports=first, now=lambda: NOW))
            await entered_post.wait()
            two = tasks.create_task(scheduler.run_due_once(session_maker, transports=other, now=lambda: NOW))
            await entered_read.wait()
            release_post.set()
            assert await one
            release_read.set()
            assert await two
        assert calls == (["templates"] if boundary == "meta_page" else ["customers"])
        assert sender.count == 0
        async with session_maker() as db:
            row = await db.scalar(select(Position).order_by(Position.id.desc()).limit(1))
            assert row.status == "waiting" and row.reason_code == scheduler.PROVIDER_PAUSE
            assert row.next_check_at == NOW + timedelta(seconds=10 if boundary == "expiry" else delay)
        assert (await reports(session_maker))[1] == [("unknown", 1)]
        assert await scheduler.run_due_once(session_maker, transports=other, now=lambda: NOW + timedelta(seconds=delay))
        if boundary == "expiry":
            assert sender.count == 0 and (await reports(session_maker))[0][-1][0] == "expired"
        else:
            assert sender.count == 1 and calls[-3:] == ["customers", who["customer_uuid"], "bookings"]


@pytest.mark.parametrize("competing_operation", ["claimed_post", "next_get", "window_expires"])
async def test_easyweek_backoff_is_durable_before_sleep(session_maker, competing_operation):
    """Another worker can already own a claim, or start checking after the original schedule stops."""
    first_batch, first, first_sender = await authorize(session_maker)
    slot = {"state": "delivered", "index": 3}
    if competing_operation == "window_expires":
        slot["attempted_at"] = NOW - timedelta(days=29) + timedelta(seconds=3)
    second_batch, second, second_sender = await authorize(
        session_maker, slots=[slot], end=29 if competing_operation == "window_expires" else 30
    )
    second.reader_obj.people = {1: 3}
    claimed_post = competing_operation == "claimed_post"
    reading, reader_batch = (second, second_batch) if claimed_post else (first, first_batch)
    async with session_maker() as db:
        schedule_id = await db.scalar(select(Schedule.id).where(Schedule.source_batch_id == reader_batch))

    opening_sender, release_sender = asyncio.Event(), asyncio.Event()
    sleeping = asyncio.Event()
    received = []

    @asynccontextmanager
    async def held_sender():
        opening_sender.set()
        await release_sender.wait()
        yield first_sender

    async def sleep(delay):
        assert delay == 9
        sleeping.set()
        await asyncio.Future()  # The test cancels the worker while it is waiting to retry.

    def throttle(request):
        received.append(request.method)
        return httpx.Response(429, headers={"Retry-After": "9"})

    # Count the other worker's physical lookup; its remaining reads use synthetic cards/history.
    who = person(3)
    next_gets = []

    def lookup(request):
        next_gets.append(request.method)
        return httpx.Response(
            200,
            json={
                "data": [{"uuid": who["customer_uuid"], "phone": who["phone"]}],
                "meta": {"current_page": 1, "last_page": 1, "total": 1},
            },
        )

    now = NOW
    async with (
        EasyWeekClient(
            api_key="test", workspace_slug="test", transport=httpx.MockTransport(throttle), sleep=sleep
        ) as throttled,
        EasyWeekClient(api_key="test", workspace_slug="test", transport=httpx.MockTransport(lookup)) as healthy,
        asyncio.timeout(15),
        asyncio.TaskGroup() as tasks,
    ):
        second.reader_obj.list_customers = healthy.list_customers
        reading.reader_obj.list_customers = throttled.list_customers
        reading.reader_obj.observing = throttled.observing
        if claimed_post:
            first.sender = held_sender
            sending = tasks.create_task(scheduler.run_due_once(session_maker, transports=first, now=lambda: now))
            await opening_sender.wait()
        waiting = tasks.create_task(scheduler.run_due_once(session_maker, transports=reading, now=lambda: now))
        await sleeping.wait()
        deadline = NOW + timedelta(seconds=9)
        async with session_maker() as db:
            persisted_before_sleep = (await db.get(Schedule, schedule_id)).cooldown_until
        if claimed_post:
            release_sender.set()
            assert await sending
            assert first_sender.count == 0
            assert (await reports(session_maker))[1] == [("unknown", 1)]
        else:
            assert await stop_schedule(session_maker, batch_id=reader_batch, schedule_id=schedule_id, principal="ops")
            # Simulate a restart while the provider's pause is still active.
            waiting.cancel()
            now += timedelta(seconds=1)
            assert await scheduler.run_due_once(session_maker, transports=second, now=lambda: now)
            assert next_gets == [] and second_sender.count == 0
            now = deadline
            assert await scheduler.run_due_once(session_maker, transports=second, now=lambda: now)
            if competing_operation == "window_expires":
                assert (await reports(session_maker))[0][-1][0] == "expired"
                assert next_gets == [] and second_sender.count == 0
            else:
                assert next_gets == ["GET"] and second_sender.count == 1
        assert persisted_before_sleep == deadline
        assert received == ["GET"]
        waiting.cancel()


@pytest.mark.parametrize("provider", ["easyweek", "meta"])
async def test_long_delay_is_anchored_to_the_response_before_reader_closes(session_maker, provider):
    _, carrier, sender = await authorize(session_maker)
    now = NOW
    deadlines_at_close = []
    calls = []

    def unavailable(request):
        calls.append(request.method)
        return httpx.Response(503, headers={"Retry-After": "120"})

    @asynccontextmanager
    async def reader():
        nonlocal now
        yield carrier.reader_obj
        async with session_maker() as session:
            deadlines_at_close.append(await session.scalar(select(Schedule.cooldown_until)))
        now += timedelta(seconds=4)

    carrier.reader = reader
    async with (
        EasyWeekClient(api_key="test", workspace_slug="test", transport=httpx.MockTransport(unavailable)) as easyweek,
        template_client(unavailable) as meta,
    ):
        if provider == "easyweek":
            carrier.reader_obj.list_customers = easyweek.list_customers
            carrier.reader_obj.observing = easyweek.observing
        else:
            carrier.templates_obj = meta
        assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: now)
    expected = NOW + timedelta(seconds=120)
    async with session_maker() as session:
        assert await session.scalar(select(Schedule.cooldown_until)) == expected
        assert await session.scalar(select(Position.next_check_at)) == expected
    assert deadlines_at_close == [expected] and calls == ["GET"] and sender.count == 0


@pytest.mark.parametrize("resumed_at", [4, 30])
@pytest.mark.parametrize("closed_after", [1, 3])
async def test_an_expired_retry_after_stays_available_inside_its_own_window(session_maker, closed_after, resumed_at):
    """Thirty seconds of window, a two second pause, and a slow client close.

    A deadline that has already passed by the time the reader is finished is not
    an absence of one: the position is checkable again at once, inside its
    original window. Treating it as "nothing is known" deferred it five minutes
    and a thirty second window expired with the attempt unspent.
    """
    anchor = NOW - timedelta(days=29) + timedelta(seconds=30)
    _, carrier, sender = await authorize(session_maker, slots=[{"state": "delivered", "attempted_at": anchor}], end=29)
    until = NOW + timedelta(seconds=30)
    clock = NOW
    calls = []

    def throttled(request):
        calls.append(request.method)
        return httpx.Response(429, headers={"Retry-After": "2"})

    @asynccontextmanager
    async def closing_reader():
        nonlocal clock
        yield carrier.reader_obj
        clock = NOW + timedelta(seconds=closed_after)

    carrier.reader = closing_reader
    async with template_client(throttled) as carrier.templates_obj:
        assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: clock)
    assert calls == ["GET"] and sender.count == 0
    resume = NOW + timedelta(seconds=max(2, closed_after))
    async with session_maker() as db:
        paused = (await db.execute(select(Position.status, Position.reason_code, Position.next_check_at))).one()
    assert paused._tuple() == ("waiting", ids.TEMPLATE_UNPROVEN, resume)

    # Nothing may go to a provider before the deadline the response named.
    del carrier.reader
    listed = []

    def approved(request):
        listed.append(request.method)
        return httpx.Response(200, json={"data": approved_meta_templates()})

    async with template_client(approved) as healthy:
        carrier.templates_obj = healthy
        await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW + timedelta(seconds=1))
        assert listed == [] and sender.count == 0
        progressed = await scheduler.run_due_once(
            session_maker, transports=carrier, now=lambda: NOW + timedelta(seconds=resumed_at)
        )
    assert progressed
    async with session_maker() as db:
        final = (await db.execute(select(Position.status, Position.reason_code))).one()
        spent = [row._tuple() for row in await db.execute(select(Send.status, Send.attempt_count))]
    if resumed_at == 30:
        # The right edge of the window is exclusive.
        assert sender.count == 0 and spent == []
        assert final._tuple() == ("expired", ids.TEMPLATE_UNPROVEN)
    else:
        assert sender.count == 1 and spent == [("accepted", 1)]
        assert final._tuple() == ("attempted", None)
    assert until == NOW + timedelta(seconds=30)
