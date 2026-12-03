"""A received backoff survives losing its PostgreSQL writer or timing out the eligibility proof."""

import asyncio
import contextlib
import os
import sys
from contextlib import AsyncExitStack
from contextvars import ContextVar
from datetime import timedelta

import httpx
import pytest
from sqlalchemy import event, func, select, text
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from altegio_bot.campaigns.easyweek_voucher_followup import schedule_cooldown
from altegio_bot.campaigns.easyweek_voucher_followup import scheduled_dispatch as scheduler
from altegio_bot.campaigns.easyweek_voucher_followup import send_identity as send_ids
from altegio_bot.campaigns.easyweek_voucher_followup.schedule import stop_schedule
from altegio_bot.models.models import EasyWeekVoucherFollowupPause as Pause
from altegio_bot.models.models import EasyWeekVoucherFollowupSchedule as Schedule
from altegio_bot.models.models import EasyWeekVoucherFollowupScheduleItem as Position
from altegio_bot.models.models import EasyWeekVoucherFollowupSend as Send
from altegio_bot.tests import test_easyweek_scheduled_pause_generations as generations
from altegio_bot.tests.easyweek_voucher_followup_fixtures import NOW
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_easyweek_scheduled_pause_generations import disconnect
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


async def test_retiring_a_registration_needs_its_own_continuous_observation(session_maker, monkeypatch):
    """A skipped observation cannot leave the next statement free to delete the token.

    The publisher received ``Retry-After: 600`` and lost both of its sessions
    before the instruction became durable. One observation starts the recovery
    interval; the next arrives after a longer gap than the recovery contract
    allows, so that interval must restart. If the row is locked while the
    observation runs, neither half of the maintenance may act on it.
    """
    batch, first, _ = await authorize(session_maker)
    second, sender = await next_recipient(session_maker)
    async with session_maker() as db:
        rule = await db.scalar(select(Schedule.id).where(Schedule.source_batch_id == batch))
    received, publishing, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    blocker, holding, freed = AsyncExitStack(), asyncio.Event(), asyncio.Event()

    def barrier(connection, cursor, statement, params, context, many):
        if (
            received.is_set()
            and not publishing.is_set()
            and "pg_advisory_xact_lock" in statement
            and schedule_cooldown.PUBLICATION_LOCK in params
        ):
            publishing.set()
            connection.connection.dbapi_connection.run_async(lambda driver: release.wait())
        if "recover_after" in statement and "SKIP LOCKED" in statement and holding.is_set() and not freed.is_set():
            # The observation has run against the locked row. Release it before
            # whatever the same maintenance does next.
            freed.set()
            connection.connection.dbapi_connection.run_async(lambda driver: blocker.aclose())

    async def throttled(request):
        received.set()
        return httpx.Response(429, headers={"Retry-After": "600"})

    def observed(elapsed):
        return scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(seconds=elapsed))

    async def registration():
        async with session_maker() as db:
            return (
                await db.execute(
                    select(Pause.cooldown_until, Pause.recover_after).where(Pause.source_schedule_id == rule)
                )
            ).one_or_none()

    event.listen(Engine, "after_cursor_execute", barrier)
    task = None
    try:
        async with asyncio.timeout(30), template_client(throttled) as first.templates_obj:
            task = asyncio.create_task(scheduler.run_due_once(session_maker, transports=first, now=lambda: NOW))
            await publishing.wait()
            async with session_maker() as db:
                token, gate, writer = (
                    await db.execute(
                        select(Pause.id, Pause.publisher_pid, Pause.witness_pid).where(Pause.publisher_pid.is_not(None))
                    )
                ).one()
            assert await registration() == (None, None)
            await disconnect(session_maker, [gate, writer])

            # One observation starts this registration's recovery interval.
            progressed = await observed(1)
            assert second.templates_obj.calls == sender.count == 0
            assert not progressed
            assert await registration() == (None, NOW + timedelta(seconds=181))

            # The row is locked while the next observation runs, and freed
            # immediately afterwards. A 199 s gap cannot inherit the interval.
            locked = await blocker.enter_async_context(session_maker.begin())
            assert await locked.scalar(select(Pause.id).where(Pause.id == token).with_for_update()) == token
            holding.set()
            progressed = await observed(200)
            assert second.templates_obj.calls == sender.count == 0
            assert not progressed
            assert await registration() == (None, NOW + timedelta(seconds=181))

            progressed = await observed(300)
            assert second.templates_obj.calls == sender.count == 0
            assert not progressed
            assert await registration() == (None, NOW + timedelta(seconds=480))

            # Positive control: continuous observations do retire it, and only
            # then is the neighbour admitted.
            for elapsed in (380, 460):
                progressed = await observed(elapsed)
                assert second.templates_obj.calls == sender.count == 0
                assert not progressed
                assert await registration() == (None, NOW + timedelta(seconds=480))
            assert await observed(480)
            assert await registration() is None
            assert sender.count == 1
    finally:
        release.set()
        freed.set()
        await blocker.aclose()
        event.remove(Engine, "after_cursor_execute", barrier)
        if task is not None:
            with contextlib.suppress(Exception):
                await task


async def test_empty_queue_still_finishes_the_recovery_of_a_dead_process(session_maker, engine):
    """The last position of all was claimed by a process that then died.

    Nothing is due afterwards, so if the ordinary passes only looked for work
    they would leave the registration outstanding for ever — holding every
    later admission and refusing the schema rollback. They must finish its
    recovery instead, with no provider request and no second attempt.
    """
    batch, carrier, sender = await authorize(session_maker)
    child = await asyncio.create_subprocess_exec(
        sys.executable,
        generations.__file__,
        str(batch),
        env={**os.environ, "DATABASE_URL": engine.url.render_as_string(hide_password=False)},
    )
    try:
        assert await asyncio.wait_for(child.wait(), 15) == 73
    finally:
        if child.returncode is None:
            child.kill()
            await child.wait()
    async with session_maker() as db:
        assert list(await db.scalars(select(Position.status))) == ["attempted"]
        assert await db.scalar(select(Pause.publisher_pid).where(Pause.publisher_pid.is_not(None))) is not None

    for elapsed in (1, 61, 121, 180):
        moment = NOW + timedelta(seconds=elapsed)
        await scheduler.recover_stale_claims(session_maker, now=moment)
        assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: moment)
        async with session_maker() as db:
            assert await db.scalar(select(func.count()).select_from(Pause)) == 1
    moment = NOW + timedelta(seconds=181)
    await scheduler.recover_stale_claims(session_maker, now=moment)
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: moment)
    async with session_maker() as db:
        assert list(await db.scalars(select(Pause.id))) == []
        claimed = (await db.execute(select(Send.attempt_count, Send.status))).one()
    assert claimed._tuple() == (1, "claimed")

    # The unanswered POST is reconciled on its own lease, and still nothing
    # reaches a provider and nothing is attempted again.
    moment = NOW + send_ids.LEASE
    await scheduler.recover_stale_claims(session_maker, now=moment)
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: moment)
    async with session_maker() as db:
        spent = (await db.execute(select(Send.attempt_count, Send.status, Send.reason_code))).one()
        assert list(await db.scalars(select(Position.status))) == ["attempted"]
    assert spent._tuple() == (1, "unknown", "followup_meta_unknown")
    assert sender.count == carrier.templates_obj.calls == 0


@pytest.mark.parametrize("empty_pass", ["lease", "recover"])
async def test_idle_pass_cannot_lock_out_the_only_due_recipient(session_maker, monkeypatch, empty_pass):
    _, carrier, sender = await authorize(session_maker)
    selected, idle_committing, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    idle = ContextVar("idle_scheduler_pass", default=False)
    batch_gate = scheduler.preview.batch_gate

    async def hold_selected(*args, **kwargs):
        selected.set()
        await idle_committing.wait()
        return await batch_gate(*args, **kwargs)

    def before_idle_commit(connection):
        if idle.get() and not idle_committing.is_set():
            idle_committing.set()
            connection.connection.dbapi_connection.run_async(lambda driver: asyncio.wait_for(release.wait(), 15))

    async def maintenance():
        idle.set(True)
        if empty_pass == "recover":
            await scheduler.recover_stale_claims(session_maker, now=NOW)
        else:
            assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)

    monkeypatch.setattr(scheduler.preview, "batch_gate", hold_selected)
    event.listen(Engine, "commit", before_idle_commit)
    try:
        async with asyncio.timeout(20), asyncio.TaskGroup() as tasks:
            due = tasks.create_task(scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW))
            await selected.wait()  # The only due position is already locked.
            tasks.create_task(maintenance())
            try:
                assert await due
            finally:
                release.set()
    finally:
        event.remove(Engine, "commit", before_idle_commit)
    assert sender.count == 1
