"""The next provider GET has its own admission, even midway through a live proof."""

import asyncio
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime

import httpx
import pytest
from sqlalchemy import select

from altegio_bot.campaigns.easyweek_voucher_delivery.delivery import DELIVERY_UNKNOWN, DeliveryOutcome
from altegio_bot.campaigns.easyweek_voucher_followup import scheduled_dispatch as scheduler
from altegio_bot.easyweek_client import EasyWeekClient
from altegio_bot.models.models import EasyWeekVoucherFollowupSchedule as Schedule
from altegio_bot.models.models import EasyWeekVoucherFollowupScheduleItem as Position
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
