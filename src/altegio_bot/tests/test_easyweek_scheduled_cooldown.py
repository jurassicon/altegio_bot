"""Exercise the shared provider admission boundary with real transactions and simulated HTTP."""

import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta
from email.utils import format_datetime

import httpx
import pytest
from sqlalchemy import select

from altegio_bot.campaigns.easyweek_voucher_delivery.delivery import VoucherDeliveryClient
from altegio_bot.campaigns.easyweek_voucher_followup import scheduled_dispatch as scheduler
from altegio_bot.campaigns.easyweek_voucher_followup.schedule import stop_schedule
from altegio_bot.models.models import EasyWeekVoucherFollowupSchedule as Schedule
from altegio_bot.models.models import EasyWeekVoucherFollowupScheduleItem as Position
from altegio_bot.models.models import EasyWeekVoucherFollowupSend as Send
from altegio_bot.scripts.clone_meta_templates_for_location import MetaTemplateClient
from altegio_bot.tests.easyweek_voucher_followup_fixtures import NOW, TemplateReader
from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import CountingSender, StubTransports
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize, reports
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic


@pytest.mark.parametrize(("header", "expires"), [("3600", False), ("http-date", True)])
async def test_post_rate_limit_is_durable_but_does_not_extend_the_second_window(session_maker, header, expires):
    opening = NOW - timedelta(days=1)
    second_attempt = NOW - timedelta(days=2) + timedelta(minutes=30) if expires else opening
    _, carrier, _ = await authorize(
        session_maker,
        slots=[{"state": "delivered", "attempted_at": when} for when in (opening, second_attempt)],
        end=2,
    )
    requests = []

    def limited(request):
        requests.append((request.method, request.url.path))
        # An HTTP-date names an instant, and the instant it names is read on
        # this run's own clock — the same reading that records the answer.
        delay = format_datetime(NOW + timedelta(hours=1), usegmt=True) if header == "http-date" else header
        return httpx.Response(429, headers={"Retry-After": delay})

    async with VoucherDeliveryClient(
        access_token="synthetic",
        graph_url="https://synthetic.invalid",
        api_version="v20.0",
        transport=httpx.MockTransport(limited),
    ) as sender:
        carrier.sender_obj = sender
        assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert len(requests) == 1 and requests[0][0] == "POST" and requests[0][1].endswith("/messages")

    # A restarted worker has fresh transports and only the database for coordination.
    available = CountingSender()
    after_restart = StubTransports(reader=carrier.reader_obj, sender=available)
    assert await scheduler.run_due_once(session_maker, transports=after_restart, now=lambda: NOW + timedelta(seconds=1))
    positions, sends = await reports(session_maker)
    assert positions == [("attempted", None), ("waiting", scheduler.PROVIDER_PAUSE)]
    assert sends == [("unknown", 1)] and available.count == 0
    async with session_maker() as db:
        pause = await db.scalar(select(Schedule.cooldown_until))
        second_check = await db.scalar(select(Position.next_check_at).order_by(Position.id.desc()).limit(1))
    assert NOW + timedelta(minutes=59) < pause <= NOW + timedelta(hours=1)
    assert second_check == min(pause, second_attempt + timedelta(days=2))
    assert await scheduler.run_due_once(session_maker, transports=after_restart, now=lambda: second_check)
    positions, sends = await reports(session_maker)
    if expires:
        assert positions[1][0] == "expired" and sends == [("unknown", 1)] and available.count == 0
    else:
        assert positions[1][0] == "attempted" and sends == [("unknown", 1), ("accepted", 1)] and available.count == 1


@pytest.mark.parametrize("stage", ["before_claim", "before_post", "in_flight"])
async def test_concurrent_pause_observes_the_claim_and_post_boundaries(session_maker, stage):
    original, first, _ = await authorize(session_maker)
    _, other, _ = await authorize(session_maker, slots=[{"state": "delivered", "index": 3}])
    other.reader_obj.people = {1: 3}
    async with session_maker() as db:
        rule = await db.scalar(select(Schedule.id).where(Schedule.source_batch_id == original))

    first_entered, release_first = asyncio.Event(), asyncio.Event()
    other_entered, release_other = asyncio.Event(), asyncio.Event()

    async def limited(request):
        first_entered.set()
        await release_first.wait()
        return httpx.Response(429, headers={"Retry-After": "10800"}, json={"error": {"code": 17}})

    class HeldTemplate(TemplateReader):
        async def list_meta_templates(self):
            if stage == "before_claim":
                other_entered.set()
                await release_other.wait()
            return await super().list_meta_templates()

    class HeldSender(CountingSender):
        async def send_voucher_template(self, **kwargs):
            answer = await super().send_voucher_template(**kwargs)
            if stage == "in_flight":
                other_entered.set()
                await release_other.wait()
            return answer

    other.templates_obj = HeldTemplate()
    sender = HeldSender()

    @asynccontextmanager
    async def open_sender():
        if stage == "before_post":
            other_entered.set()
            await release_other.wait()
        yield sender

    other.sender = open_sender
    async with MetaTemplateClient(
        token="test",
        waba_id="synthetic",
        graph_url="https://graph.facebook.com",
        api_version="v19.0",
        timeout_seconds=1,
        transport=httpx.MockTransport(limited),
    ) as client:
        first.templates_obj = client
        async with asyncio.timeout(10), asyncio.TaskGroup() as tasks:
            first_task = tasks.create_task(scheduler.run_due_once(session_maker, transports=first, now=lambda: NOW))
            await first_entered.wait()
            assert await stop_schedule(session_maker, batch_id=original, schedule_id=rule, principal="ops")
            other_task = tasks.create_task(scheduler.run_due_once(session_maker, transports=other, now=lambda: NOW))
            await other_entered.wait()
            if stage == "before_post":
                assert (await reports(session_maker))[1] == [("claimed", 1)]
                assert sender.count == 0
            release_first.set()
            assert await first_task
            async with session_maker() as db:
                assert (await db.get(Schedule, rule)).cooldown_until == NOW + timedelta(hours=3)
            release_other.set()
            assert await other_task
    positions, sends = await reports(session_maker)
    if stage == "in_flight":
        assert positions[1] == ("attempted", None) and sends == [("accepted", 1)] and sender.count == 1
    elif stage == "before_post":
        assert positions[1] == ("attempted", None) and sends == [("unknown", 1)] and sender.count == 0
        async with session_maker() as db:
            assert (await db.get(Schedule, rule)).cooldown_until == NOW + timedelta(hours=3)
            outcome = (await db.scalars(select(Send))).one()
            assert outcome.reason_code == "followup_provider_pause_before_post" and outcome.http_status is None
        assert not await scheduler.run_due_once(session_maker, transports=other, now=lambda: NOW + timedelta(hours=3))
        assert sender.count == 0
    else:
        assert positions[1] == ("waiting", scheduler.PROVIDER_PAUSE) and sends == [] and sender.count == 0
        async with session_maker() as db:
            assert await db.scalar(select(Position.next_check_at).order_by(Position.id.desc()).limit(1)) == (
                NOW + timedelta(hours=3)
            )


async def test_failed_pause_read_after_claim_keeps_the_spent_attempt_and_skips_http(session_maker, monkeypatch):
    from altegio_bot.campaigns.easyweek_voucher_followup import schedule_cooldown

    _, carrier, sender = await authorize(session_maker)

    async def unavailable(session, moment):
        raise ConnectionRefusedError("synthetic lost database connection")

    @asynccontextmanager
    async def open_sender():
        with monkeypatch.context() as patch:
            patch.setattr(schedule_cooldown, "active_until", unavailable)
            yield sender

    carrier.sender = open_sender
    assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    assert await reports(session_maker) == ([("attempted", None)], [("unknown", 1)])
    async with session_maker() as db:
        saved = (await db.scalars(select(Send))).one()
        assert saved.reason_code == "followup_provider_pause_unavailable_before_post"
        assert saved.http_status is None
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW + timedelta(minutes=1))
    assert sender.count == 0
