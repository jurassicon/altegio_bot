"""Provider backoff survives the handoff and expires independently of its source schedule."""

import asyncio
from contextlib import AsyncExitStack
from datetime import timedelta

import httpx
import pytest
from sqlalchemy import event, select, text
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from altegio_bot.campaigns.easyweek_voucher_followup import schedule_cooldown
from altegio_bot.campaigns.easyweek_voucher_followup import scheduled_dispatch as scheduler
from altegio_bot.campaigns.easyweek_voucher_followup.schedule import stop_schedule
from altegio_bot.models.models import EasyWeekVoucherFollowupSchedule as Schedule
from altegio_bot.models.models import EasyWeekVoucherFollowupSend as Send
from altegio_bot.tests.easyweek_voucher_followup_fixtures import NOW
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_easyweek_scheduled_read_admission import template_client
from altegio_bot.tests.test_easyweek_scheduled_response_headers import meta_sender, next_recipient


@pytest.mark.parametrize("method", ["GET", "POST"])
@pytest.mark.parametrize("disconnect", [False, True])
async def test_pause_survives_disconnect_before_the_writer_acquires_its_lock(
    session_maker, engine, monkeypatch, method, disconnect
):
    batch, first, _ = await authorize(session_maker)
    second, sender = await next_recipient(session_maker)
    async with session_maker() as db:
        rule = await db.scalar(select(Schedule.id).where(Schedule.source_batch_id == batch))
    tag = "synthetic_outer_handoff"
    pool = create_async_engine(engine.url, connect_args={"server_settings": {"application_name": tag}})
    sessions = async_sessionmaker(pool, expire_on_commit=False)
    writing, release = asyncio.Event(), asyncio.Event()
    extend = schedule_cooldown.extend

    async def before_inner(connection, schedule_id, deadline):
        if rule == schedule_id and not writing.is_set():
            writing.set()
            await release.wait()
        await extend(connection, schedule_id, deadline)

    monkeypatch.setattr(schedule_cooldown, "extend", before_inner)
    requests = []

    async def throttled(request):
        requests.append(request.method)
        if method == "GET":
            assert await stop_schedule(session_maker, batch_id=batch, schedule_id=rule, principal="ops")
        return httpx.Response(429, headers={"Retry-After": "3600"})

    try:
        async with asyncio.timeout(15), AsyncExitStack() as stack:
            if method == "GET":
                first.templates_obj = await stack.enter_async_context(template_client(throttled))
            else:
                first.sender = lambda: meta_sender(throttled)
            task = asyncio.create_task(scheduler.run_due_once(sessions, transports=first, now=lambda: NOW))
            try:
                await writing.wait()
                async with session_maker() as db:
                    gate = await db.scalar(
                        text(
                            "SELECT a.pid FROM pg_stat_activity a JOIN pg_locks l ON a.pid=l.pid "
                            "WHERE a.application_name=:tag AND l.locktype='advisory' AND l.granted "
                            "AND l.objid=(hashtext(:key)::bigint & 4294967295)"
                        ),
                        {"tag": tag, "key": schedule_cooldown.PUBLICATION_LOCK},
                    )
                    assert gate is not None
                    if disconnect:
                        assert await db.scalar(text("SELECT pg_terminate_backend(:pid, 3000)"), {"pid": gate})
                await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(seconds=2))
                assert second.templates_obj.calls == sender.count == 0
                async with session_maker() as db:
                    assert (await db.scalars(select(Send.attempt_count))).all() == ([1] if method == "POST" else [])
            finally:
                release.set()
                await task
        assert requests == [method]
        assert await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(hours=1))
        assert sender.count == 1
    finally:
        await pool.dispose()


@pytest.mark.parametrize("method", ["GET", "POST"])
@pytest.mark.parametrize(("offset", "later"), [(0, False), (1, False), (0, True)])
async def test_an_unrelated_slot_can_continue_at_the_deadline_while_source_remains_locked(
    session_maker, method, offset, later
):
    batch, first, _ = await authorize(session_maker)
    second, sender = await next_recipient(session_maker)
    async with session_maker() as db:
        rule = await db.scalar(select(Schedule.id).where(Schedule.source_batch_id == batch))
    clock = NOW
    held = AsyncExitStack()
    requests = []

    async def throttled(request):
        if later:
            async with session_maker.begin() as db:
                await schedule_cooldown.extend(db, rule, NOW + timedelta(seconds=7))
        assert await stop_schedule(session_maker, batch_id=batch, schedule_id=rule, principal="ops")
        session = await held.enter_async_context(session_maker.begin())
        await session.scalar(select(Schedule.id).where(Schedule.id == rule).with_for_update())
        requests.append(request.method)
        return httpx.Response(429, headers={"Retry-After": "2"})

    tick = None
    try:
        async with AsyncExitStack() as stack:
            if method == "GET":
                first.templates_obj = await stack.enter_async_context(template_client(throttled))
            else:
                first.sender = lambda: meta_sender(throttled)
            # One executor must finish the first tick while the separate DB
            # session still locks the stopped schedule; then it can serve another.
            tick = asyncio.create_task(scheduler.run_due_once(session_maker, transports=first, now=lambda: clock))
            done, _ = await asyncio.wait([tick], timeout=3)
            assert tick in done and await tick
            async with session_maker() as db:
                attempts = (await db.execute(select(Send.attempt_count, Send.http_status))).all()
                assert attempts == ([(1, 429)] if method == "POST" else [])
            clock = NOW + timedelta(seconds=1)
            await scheduler.run_due_once(session_maker, transports=second, now=lambda: clock)
            assert second.templates_obj.calls == sender.count == 0
            clock = NOW + timedelta(seconds=2 + offset)
            if later:
                await scheduler.run_due_once(session_maker, transports=second, now=lambda: clock)
                assert second.templates_obj.calls == sender.count == 0
                clock = NOW + timedelta(seconds=7)
            assert await scheduler.run_due_once(session_maker, transports=second, now=lambda: clock)
            assert second.templates_obj.calls == sender.count == 1
            assert requests == [method]
    finally:
        await held.aclose()
        if tick is not None:
            await tick


async def test_losing_the_publisher_before_its_first_durable_write_holds_admission(session_maker):
    _, first, _ = await authorize(session_maker)
    second, sender = await next_recipient(session_maker)
    received, locked, finish = asyncio.Event(), asyncio.Event(), asyncio.Event()
    victims = []

    def response(request):
        received.set()
        return httpx.Response(429, headers={"Retry-After": "60"})

    def suspend(connection, cursor, stmt, params, context, many):
        if (
            victims
            or not received.is_set()
            or "pg_advisory_xact_lock" not in stmt
            or schedule_cooldown.PUBLICATION_LOCK not in params
        ):
            return
        victims.append(connection.connection.driver_connection.get_server_pid())
        locked.set()
        connection.connection.dbapi_connection.run_async(lambda driver: finish.wait())

    event.listen(Engine, "after_cursor_execute", suspend)
    try:
        async with asyncio.timeout(15):
            first.sender = lambda: meta_sender(response)
            first_tick = asyncio.create_task(scheduler.run_due_once(session_maker, transports=first, now=lambda: NOW))
            try:
                await locked.wait()
                async with session_maker() as db:
                    assert await db.scalar(text("SELECT pg_terminate_backend(:pid, 3000)"), {"pid": victims[0]})
                await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(seconds=1))
                assert second.templates_obj.calls == sender.count == 0
            finally:
                finish.set()
                await first_tick
            assert await scheduler.run_due_once(
                session_maker, transports=second, now=lambda: NOW + timedelta(seconds=60)
            )
            assert sender.count == 1
    finally:
        event.remove(Engine, "after_cursor_execute", suspend)


async def test_authoritative_deadline_survives_lost_commit_acknowledgement(session_maker, engine, monkeypatch):
    _, first, _ = await authorize(session_maker)
    second, sender = await next_recipient(session_maker)
    requests, writes = [], []
    now = NOW
    lost = False

    def response(request):
        requests.append(request.method)
        return httpx.Response(429, headers={"Retry-After": "60"})

    def written(connection, cursor, statement, *args):
        if statement.startswith("UPDATE easyweek_voucher_followup_pauses SET cooldown_until="):
            writes.append(connection.connection)

    commit = engine.dialect.do_commit

    def lose_ack(connection):
        nonlocal now, lost
        commit(connection)
        if writes and connection is writes[0] and not lost:
            lost = True
            now += timedelta(seconds=4)
            raise OSError("synthetic lost acknowledgement of a completed commit")

    event.listen(Engine, "after_cursor_execute", written)
    monkeypatch.setattr(engine.dialect, "do_commit", lose_ack)
    try:
        first.sender = lambda: meta_sender(response)
        assert await scheduler.run_due_once(session_maker, transports=first, now=lambda: now)
    finally:
        event.remove(Engine, "after_cursor_execute", written)
    assert lost and len(writes) == 2 and requests == ["POST"]
    async with session_maker() as db:
        assert await schedule_cooldown.active_until(db, NOW) == schedule_cooldown.ProviderPause(
            NOW + timedelta(minutes=1), True
        )
        assert (await db.execute(select(Send.attempt_count, Send.http_status))).all() == [(1, 429)]
    await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(seconds=59))
    assert sender.count == 0
    assert await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(minutes=1))
    assert sender.count == 1
