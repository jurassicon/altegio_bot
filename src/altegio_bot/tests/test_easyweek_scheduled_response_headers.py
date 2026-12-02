"""Provider backoff belongs to the received headers even when the pool or response body fails."""

import asyncio
from contextlib import AsyncExitStack
from datetime import timedelta

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from altegio_bot.campaigns.easyweek_voucher_delivery.delivery import VoucherDeliveryClient
from altegio_bot.campaigns.easyweek_voucher_followup import scheduled_dispatch as scheduler
from altegio_bot.campaigns.easyweek_voucher_followup.schedule import stop_schedule
from altegio_bot.easyweek_client import EasyWeekClient
from altegio_bot.models.models import EasyWeekVoucherFollowupSchedule as Schedule
from altegio_bot.models.models import EasyWeekVoucherFollowupSend as Send
from altegio_bot.tests.easyweek_voucher_followup_fixtures import NOW
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_easyweek_scheduled_read_admission import template_client
from altegio_bot.workers import easyweek_voucher_followup_worker as worker


def meta_sender(handler):
    return VoucherDeliveryClient(
        access_token="test",
        graph_url="https://meta.invalid",
        api_version="v19.0",
        transport=httpx.MockTransport(handler),
    )


async def next_recipient(session_maker):
    _, carrier, sender = await authorize(session_maker, slots=[{"state": "delivered", "index": 3}])
    carrier.reader_obj.people = {1: 3}
    return carrier, sender


@pytest.mark.parametrize("method", ["GET", "POST"])
async def test_one_pool_checkout_timeout_preserves_retry_after(session_maker, engine, monkeypatch, method):
    batch, first, _ = await authorize(session_maker)
    second, second_sender = await next_recipient(session_maker)
    async with session_maker() as session:
        schedule_id = await session.scalar(select(Schedule.id).where(Schedule.source_batch_id == batch))

    limited = create_async_engine(engine.url, pool_size=1, max_overflow=0, pool_timeout=0.1)
    sessions = async_sessionmaker(limited, expire_on_commit=False)
    clock = NOW
    calls = []
    checked_out, timed_out = asyncio.Event(), asyncio.Event()
    pool = limited.sync_engine.pool
    checkout = pool._do_get

    def observe_checkout():
        nonlocal clock
        try:
            return checkout()
        except PoolTimeout:
            assert not timed_out.is_set()
            clock += timedelta(seconds=3)
            timed_out.set()
            raise

    monkeypatch.setattr(pool, "_do_get", observe_checkout)

    async def occupy_pool():
        async with limited.connect():
            checked_out.set()
            await timed_out.wait()

    async def answer(request):
        calls.append(request.method)
        if method == "GET":
            assert await stop_schedule(session_maker, batch_id=batch, schedule_id=schedule_id, principal="ops")
        tasks.create_task(occupy_pool())
        await checked_out.wait()
        return httpx.Response(429, headers={"Retry-After": "3600"})

    tick = scheduler.run_due_once

    async def tick_at(maker, *, transports):
        return await tick(maker, transports=transports, now=lambda: clock)

    monkeypatch.setattr(scheduler, "run_due_once", tick_at)
    monkeypatch.setattr(worker, "utcnow", lambda: clock)
    try:
        async with asyncio.timeout(10), asyncio.TaskGroup() as tasks, AsyncExitStack() as clients:
            if method == "GET":
                first.templates_obj = await clients.enter_async_context(template_client(answer))
            else:
                first.sender = lambda: meta_sender(answer)
            await worker.run_worker(sessions, transports=first, poll_sec=0, max_iterations=1)
        assert timed_out.is_set()
        await worker.run_worker(sessions, transports=second, poll_sec=0, max_iterations=1)
    finally:
        await limited.dispose()

    assert calls == [method]
    assert second_sender.count == 0
    async with session_maker() as session:
        rule = await session.get(Schedule, schedule_id)
        assert rule.cooldown_until == NOW + timedelta(hours=1)
        assert (rule.stopped_at is not None) == (method == "GET")
        sends = (await session.execute(select(Send.http_status, Send.answered_at, Send.attempt_count))).all()
        assert sends == ([(429, NOW, 1)] if method == "POST" else [])


class InterruptedBody(httpx.AsyncByteStream):
    async def __aiter__(self):
        yield b'{"messages":[{"id":"wamid.partial"}'
        raise httpx.ReadError("body interrupted after headers")


@pytest.mark.parametrize(
    ("stage", "status", "header", "delay"),
    [
        ("meta_post", 429, "3600", 3600),
        ("meta_post", 503, "3600", 3600),
        ("meta_post", 429, None, 300),
        ("meta_template", 429, "3600", 3600),
        ("easyweek", 503, "3600", 3600),
    ],
)
async def test_retry_after_committed_before_discarding_incomplete_body(session_maker, stage, status, header, delay):
    batch, first, first_sender = await authorize(session_maker)
    second, second_sender = await next_recipient(session_maker)
    clock = NOW
    calls, pauses_at_close = [], []
    deadline = NOW + timedelta(seconds=delay)

    class InterruptedAfterHeaders(InterruptedBody):
        async def aclose(self):
            nonlocal clock
            async with session_maker() as session:
                pauses_at_close.append(
                    await session.scalar(select(Schedule.cooldown_until).where(Schedule.source_batch_id == batch))
                )
            clock += timedelta(seconds=3)

    def answer(request):
        calls.append(request.method)
        return httpx.Response(
            status, headers={"Retry-After": header} if header else {}, stream=InterruptedAfterHeaders()
        )

    async with AsyncExitStack() as clients:
        if stage == "easyweek":
            reader = await clients.enter_async_context(
                EasyWeekClient(
                    api_key="test", workspace_slug="test", transport=httpx.MockTransport(answer), max_attempts=2
                )
            )
            first.reader_obj.list_customers = reader.list_customers
            first.reader_obj.observing = reader.observing
        elif stage == "meta_template":
            first.templates_obj = await clients.enter_async_context(template_client(answer))
        else:
            first.sender = lambda: meta_sender(answer)
        assert await scheduler.run_due_once(session_maker, transports=first, now=lambda: clock)
    assert await scheduler.run_due_once(session_maker, transports=second, now=lambda: deadline - timedelta(seconds=1))
    assert first_sender.count == second_sender.count == 0
    assert calls == (["POST"] if stage == "meta_post" else ["GET"])
    assert pauses_at_close == [deadline]
    async with session_maker() as session:
        assert (
            await session.scalar(select(Schedule.cooldown_until).where(Schedule.source_batch_id == batch)) == deadline
        )
        sends = (await session.execute(select(Send.http_status, Send.answered_at, Send.attempt_count))).all()
        assert sends == ([(status, NOW, 1)] if stage == "meta_post" else [])


@pytest.mark.parametrize("http_status", [None, 200, 503])
async def test_incomplete_post_response_cannot_claim_acceptance(session_maker, http_status):
    batch, carrier, _ = await authorize(session_maker)
    calls = []
    clock = NOW
    result_time = NOW + timedelta(seconds=2)

    def answer(request):
        nonlocal clock
        calls.append(request.method)
        clock = result_time
        if http_status is None:
            raise httpx.ReadTimeout("no response headers")
        return httpx.Response(http_status, stream=InterruptedBody())

    carrier.sender = lambda: meta_sender(answer)
    assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: clock)
    async with session_maker() as session:
        assert await session.scalar(select(Schedule.cooldown_until).where(Schedule.source_batch_id == batch)) is None
        row = (await session.scalars(select(Send))).one()
        assert row.status == "unknown" and row.attempt_count == 1 and row.provider_message_id is None
        assert row.http_status == http_status and row.answered_at == result_time
    assert calls == ["POST"]
