"""A received backoff survives losing its PostgreSQL writer or timing out the eligibility proof."""

import asyncio
from contextlib import AsyncExitStack
from datetime import timedelta

import httpx
import pytest
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from altegio_bot.campaigns.easyweek_voucher_followup import schedule_cooldown
from altegio_bot.campaigns.easyweek_voucher_followup import scheduled_dispatch as scheduler
from altegio_bot.campaigns.easyweek_voucher_followup.schedule import stop_schedule
from altegio_bot.models.models import EasyWeekVoucherFollowupPause as Pause
from altegio_bot.models.models import EasyWeekVoucherFollowupSchedule as Schedule
from altegio_bot.models.models import EasyWeekVoucherFollowupSend as Send
from altegio_bot.tests.easyweek_voucher_followup_fixtures import NOW
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_easyweek_scheduled_read_admission import template_client
from altegio_bot.tests.test_easyweek_scheduled_response_headers import meta_sender, next_recipient


@pytest.mark.parametrize("method", ["GET", "POST"])
@pytest.mark.parametrize("disconnect", ["writer", "admission"])
async def test_disconnect_after_pause_update_before_commit(session_maker, engine, monkeypatch, method, disconnect):
    batch, first, _ = await authorize(session_maker)
    second, sender = await next_recipient(session_maker)
    tag = "synthetic_publication_disconnect"
    original = create_async_engine(
        engine.url,
        pool_size=1,
        max_overflow=0,
        pool_timeout=2,
        connect_args={"server_settings": {"application_name": tag}},
    )
    sessions = async_sessionmaker(original, expire_on_commit=False)
    async with session_maker() as db:
        rule = await db.scalar(select(Schedule.id).where(Schedule.source_batch_id == batch))

    clock = NOW
    received = []
    backend = None
    written, finish_first_write = asyncio.Event(), asyncio.Event()
    extend = schedule_cooldown.extend

    async def before_commit(connection, schedule_id, deadline):
        nonlocal backend
        await extend(connection, schedule_id, deadline)
        if backend is None:
            backend = await connection.scalar(text("SELECT pg_backend_pid()"))
            written.set()
            await finish_first_write.wait()

    monkeypatch.setattr(schedule_cooldown, "extend", before_commit)

    async def response(request):
        received.append(request.method)
        if method == "GET":
            assert await stop_schedule(session_maker, batch_id=batch, schedule_id=rule, principal="ops")
        return httpx.Response(429, headers={"Retry-After": "3600"})

    try:
        async with asyncio.timeout(15), AsyncExitStack() as clients:
            if method == "GET":
                first.templates_obj = await clients.enter_async_context(template_client(response))
            else:
                first.sender = lambda: meta_sender(response)
            task = asyncio.create_task(scheduler.run_due_once(sessions, transports=first, now=lambda: clock))
            try:
                await written.wait()
                async with original.connect(), session_maker() as db:
                    victim = backend
                    if disconnect == "admission":
                        # The previous implementation kept both roles on one
                        # backend. If separate, interrupt only the outer gate.
                        victim = await db.scalar(
                            text(
                                "SELECT activity.pid FROM pg_stat_activity activity "
                                "JOIN pg_locks l ON l.pid=activity.pid "
                                "WHERE activity.application_name=:app AND l.locktype='advisory' AND l.granted "
                                "ORDER BY (activity.pid=:writer), activity.pid LIMIT 1"
                            ),
                            {"app": tag, "writer": backend},
                        )
                    assert victim is not None
                    assert await db.scalar(text("SELECT pg_terminate_backend(:pid, 3000)"), {"pid": victim})
                    assert (await db.get(Schedule, rule)).cooldown_until is None
                    clock += timedelta(seconds=3)
                    await scheduler.run_due_once(session_maker, transports=second, now=lambda: clock)
                    assert second.templates_obj.calls == 0
                    assert second.reader_obj.order_calls == []
                    assert sender.count == 0
                    finish_first_write.set()
                    # Even with all ordinary checkouts occupied the received
                    # deadline must become durable. Only then release the pool.
                    async with asyncio.timeout(2):
                        while await db.scalar(select(Schedule.cooldown_until).where(Schedule.id == rule)) is None:
                            await asyncio.sleep(0.01)
            finally:
                finish_first_write.set()
                await task
    finally:
        await original.dispose()

    deadline = NOW + timedelta(hours=1)
    assert received == [method]
    async with session_maker() as db:
        assert (await db.get(Schedule, rule)).cooldown_until == deadline
        results = (await db.execute(select(Send.http_status, Send.attempt_count))).all()
        assert results == ([(429, 1)] if method == "POST" else [])
    assert await scheduler.run_due_once(session_maker, transports=second, now=lambda: deadline)
    assert sender.count == 1


async def test_proof_timeout_while_the_authoritative_pause_write_is_blocked(session_maker, engine, monkeypatch):
    batch, first, _ = await authorize(session_maker)
    second, sender = await next_recipient(session_maker)
    tag = "synthetic_publication_deadline"
    pool = create_async_engine(engine.url, connect_args={"server_settings": {"application_name": tag}})
    sessions = async_sessionmaker(pool, expire_on_commit=False)
    async with session_maker() as db:
        rule = await db.scalar(select(Schedule.id).where(Schedule.source_batch_id == batch))

    timeout = asyncio.timeout
    proof = None

    def proof_timer(seconds):
        nonlocal proof
        timer = timeout(seconds)
        if seconds == scheduler.MAX_PROOF_AGE.total_seconds():
            proof = timer
        return timer

    monkeypatch.setattr(scheduler.asyncio, "timeout", proof_timer)
    received = []
    ready = asyncio.Event()
    blocker = AsyncExitStack()

    async def response(request):
        received.append(request.method)
        assert await stop_schedule(session_maker, batch_id=batch, schedule_id=rule, principal="ops")
        session = await blocker.enter_async_context(session_maker.begin())
        assert await session.scalar(select(Pause.id).where(Pause.source_schedule_id == rule).with_for_update())
        ready.set()
        return httpx.Response(429, headers={"Retry-After": "3600"})

    async def backend_count(db, predicate):
        return await db.scalar(
            text("SELECT count(*) FROM pg_stat_activity WHERE application_name=:app AND " + predicate), {"app": tag}
        )

    try:
        async with timeout(15), template_client(response) as first.templates_obj:
            task = asyncio.create_task(scheduler.run_due_once(sessions, transports=first, now=lambda: NOW))
            try:
                await ready.wait()
                async with session_maker() as observer:
                    while not await backend_count(observer, "query LIKE 'UPDATE %' AND wait_event_type='Lock'"):
                        # PostgreSQL caches activity statistics within a transaction.
                        await observer.rollback()
                        await asyncio.sleep(0.01)
                    proof.reschedule(asyncio.get_running_loop().time())
                    while not proof.expired():
                        await asyncio.sleep(0)
                await blocker.aclose()
                async with timeout(3):
                    await asyncio.shield(task)
                async with session_maker() as observer:
                    assert not await backend_count(observer, "state LIKE 'idle in transaction%'")
                    assert (await observer.get(Schedule, rule)).cooldown_until == NOW + timedelta(hours=1)
                assert received == ["GET"]
                await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(minutes=1))
                assert second.templates_obj.calls == 0
                assert second.reader_obj.order_calls == []
                assert sender.count == 0
                assert await scheduler.run_due_once(
                    session_maker, transports=second, now=lambda: NOW + timedelta(hours=1)
                )
                assert sender.count == 1
            finally:
                await blocker.aclose()
                if not task.done():
                    # On the old implementation its detached backend can keep
                    # the session lock forever. Remove only this test's blocker.
                    async with session_maker() as db:
                        await db.execute(
                            text(
                                "SELECT pg_terminate_backend(pid,3000) FROM pg_stat_activity "
                                "WHERE application_name=:tag AND state LIKE 'idle in transaction%'"
                            ),
                            {"tag": tag},
                        )
                    await task
    finally:
        await pool.dispose()
