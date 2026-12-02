"""A received response outlives losing its database sessions, but not its HTTP cleanup."""

import asyncio
import os
import sys
from contextlib import AsyncExitStack, asynccontextmanager
from contextvars import ContextVar
from datetime import timedelta

import httpx
import pytest
import respx
from asyncpg import CannotConnectNowError
from pydantic import SecretStr
from sqlalchemy import delete, event, select, text, update
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from altegio_bot.campaigns.easyweek_voucher_followup import schedule_cooldown as cooldown
from altegio_bot.campaigns.easyweek_voucher_followup import scheduled_dispatch as scheduler
from altegio_bot.campaigns.easyweek_voucher_followup.schedule import stop_schedule
from altegio_bot.models.models import EasyWeekVoucherFollowupPause as Pause
from altegio_bot.models.models import EasyWeekVoucherFollowupSchedule as Schedule
from altegio_bot.models.models import EasyWeekVoucherFollowupSend as Send
from altegio_bot.settings import settings
from altegio_bot.tests.easyweek_voucher_followup_fixtures import NOW, approved_meta_templates, location_map
from altegio_bot.tests.easyweek_voucher_followup_send_fixtures import CountingSender, StubTransports
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_easyweek_scheduled_read_admission import template_client
from altegio_bot.tests.test_easyweek_scheduled_response_headers import meta_sender, next_recipient
from altegio_bot.tests.test_easyweek_voucher_followup_preview import FakeHistoryReader


async def disconnect(sessions, pids):
    async with sessions() as db:
        for pid in pids:
            assert await db.scalar(text("SELECT pg_terminate_backend(:pid, 3000)"), {"pid": pid})


@pytest.mark.parametrize("method", ["GET", "POST"])
@pytest.mark.parametrize("race", ["stale_snapshot", "both_disconnected"])
async def test_received_429_prevents_other_http_during_publication(session_maker, monkeypatch, method, race):
    monkeypatch.setattr(cooldown, "PERSIST_RETRY_SECONDS", 0.05, raising=False)
    batch, first, _ = await authorize(session_maker)
    second, sender = await next_recipient(session_maker)
    async with session_maker() as db:
        rule = await db.scalar(select(Schedule.id).where(Schedule.source_batch_id == batch))
    registering = ContextVar("competing_registration", default=False)
    snapshot, allow_registration = asyncio.Event(), asyncio.Event()
    received, publishing, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    activity_reads = 0
    requests = []

    async def stale_registration():
        registering.set(True)
        async with cooldown.reserve_publication(session_maker, rule, NOW):
            pass

    def barrier(connection, cursor, stmt, params, context, many):
        nonlocal activity_reads
        if registering.get() and "SELECT pid, backend_start FROM pg_stat_activity" in stmt:
            activity_reads += 1
            if activity_reads == 2:
                snapshot.set()
                connection.connection.dbapi_connection.run_async(lambda driver: allow_registration.wait())
        if (
            received.is_set()
            and not publishing.is_set()
            and "pg_advisory_xact_lock" in stmt
            and cooldown.PUBLICATION_LOCK in params
        ):
            publishing.set()
            connection.connection.dbapi_connection.run_async(lambda driver: release.wait())

    async def throttled(request):
        requests.append(request.method)
        if method == "GET":
            assert await stop_schedule(session_maker, batch_id=batch, schedule_id=rule, principal="ops")
        received.set()
        return httpx.Response(429, headers={"Retry-After": "60"})

    event.listen(Engine, "after_cursor_execute", barrier)
    tasks = []
    try:
        async with asyncio.timeout(15), AsyncExitStack() as stack:
            if race == "stale_snapshot":
                registration = asyncio.create_task(stale_registration())
                tasks.append(registration)
                await snapshot.wait()
            if method == "GET":
                first.templates_obj = await stack.enter_async_context(template_client(throttled))
            else:
                # A completed GET generation must not exempt the subsequent POST.
                first.templates_obj = await stack.enter_async_context(
                    template_client(lambda request: httpx.Response(200, json={"data": approved_meta_templates()}))
                )
                first.sender = lambda: meta_sender(throttled)
            task = asyncio.create_task(scheduler.run_due_once(session_maker, transports=first, now=lambda: NOW))
            tasks.append(task)
            try:
                await publishing.wait()
                async with session_maker() as db:
                    token, gate, writer = (
                        await db.execute(
                            select(Pause.id, Pause.publisher_pid, Pause.witness_pid).where(
                                Pause.publisher_pid.is_not(None)
                            )
                        )
                    ).one()
                if race == "stale_snapshot":
                    allow_registration.set()
                    await registration
                    async with session_maker() as db:
                        assert await db.scalar(select(Pause.id).where(Pause.id == token)) == token
                await disconnect(session_maker, [gate] if race == "stale_snapshot" else [gate, writer])
                await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(seconds=1))
                assert second.reader_obj.order_calls == []
                assert second.templates_obj.calls == sender.count == 0
                async with session_maker() as db:
                    assert list(await db.scalars(select(Send.attempt_count))) == ([1] if method == "POST" else [])
            finally:
                release.set()
                allow_registration.set()
                await asyncio.gather(*tasks)
            await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(seconds=59))
            assert sender.count == 0
            assert await scheduler.run_due_once(
                session_maker, transports=second, now=lambda: NOW + timedelta(seconds=60)
            )
            assert sender.count == 1 and requests == [method]
    finally:
        release.set()
        allow_registration.set()
        event.remove(Engine, "after_cursor_execute", barrier)


@pytest.mark.parametrize("status", [200, 429])
async def test_completed_post_does_not_block_other_recipient_during_http_close(session_maker, status):
    _, first, _ = await authorize(session_maker)
    second, sender = await next_recipient(session_maker)
    finalized, release = asyncio.Event(), asyncio.Event()
    victim = None

    async def response(request):
        nonlocal victim
        async with session_maker() as db:
            victim = await db.scalar(select(Pause.publisher_pid).where(Pause.publisher_pid.is_not(None)))
            assert victim is not None
        return httpx.Response(
            status,
            headers={"Retry-After": "2"} if status == 429 else {},
            json={"messages": [{"id": "wamid.synthetic.first"}]},
        )

    @asynccontextmanager
    async def first_sender():
        async with meta_sender(response) as client:
            yield client
            finalized.set()
            await release.wait()

    first.sender = first_sender
    task = asyncio.create_task(scheduler.run_due_once(session_maker, transports=first, now=lambda: NOW))
    try:
        async with asyncio.timeout(10):
            await finalized.wait()
            async with session_maker() as db:
                assert (await db.execute(select(Send.attempt_count, Send.http_status))).one() == (1, status)
            await disconnect(session_maker, [victim])
            if status == 429:
                await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(seconds=1))
                assert second.templates_obj.calls == sender.count == 0
            assert await scheduler.run_due_once(
                session_maker, transports=second, now=lambda: NOW + timedelta(seconds=2 if status == 429 else 0)
            )
            assert second.templates_obj.calls == sender.count == 1
    finally:
        release.set()
        await task


async def test_missing_generation_cannot_silently_drop_a_received_deadline(session_maker, monkeypatch):
    batch, first, _ = await authorize(session_maker)
    second, sender = await next_recipient(session_maker)
    async with session_maker() as db:
        rule = await db.scalar(select(Schedule.id).where(Schedule.source_batch_id == batch))
    writing, release = asyncio.Event(), asyncio.Event()
    extend = cooldown.extend

    async def hold_projection(conn, schedule_id, deadline):
        if not writing.is_set():
            writing.set()
            await release.wait()
        await extend(conn, schedule_id, deadline)

    monkeypatch.setattr(cooldown, "extend", hold_projection)

    async def reply(request):
        async with session_maker.begin() as db:
            removed = await db.scalar(delete(Pause).where(Pause.source_schedule_id == rule).returning(Pause.id))
            assert removed is not None
        return httpx.Response(429, headers={"Retry-After": "60"})

    first.sender = lambda: meta_sender(reply)
    task = asyncio.create_task(scheduler.run_due_once(session_maker, transports=first, now=lambda: NOW))
    try:
        async with asyncio.timeout(10):
            await writing.wait()
            async with session_maker() as db:
                assert await db.scalar(
                    select(Pause.cooldown_until).where(Pause.source_schedule_id == rule)
                ) == NOW + timedelta(seconds=60)
            await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(seconds=1))
            assert second.templates_obj.calls == sender.count == 0
    finally:
        release.set()
        await task


async def _crash_in_synthetic_post(batch):
    settings.easyweek_voucher_delivery_hmac_key = SecretStr("k" * 48)
    settings.easyweek_voucher_delivery_hmac_key_id = "test-key-1"
    settings.easyweek_location_map = location_map()
    settings.easyweek_voucher_followup_send_enabled = True
    settings.easyweek_voucher_followup_executor_enabled = True
    settings.easyweek_voucher_followup_scheduler_enabled = True
    engine = create_async_engine(os.environ["DATABASE_URL"])

    class CrashingSender(CountingSender):
        async def send_voucher_template(self, **kwargs):
            os._exit(73)

    with respx.mock(assert_all_mocked=True):
        await scheduler.run_due_once(
            async_sessionmaker(engine, expire_on_commit=False),
            transports=StubTransports(reader=FakeHistoryReader(batch_id=batch), sender=CrashingSender()),
            now=lambda: NOW,
        )
    await engine.dispose()


async def test_dead_executor_eventually_releases_its_unfinished_response_without_repeating_post(session_maker, engine):
    batch, _, _ = await authorize(session_maker)
    child = await asyncio.create_subprocess_exec(
        sys.executable,
        __file__,
        str(batch),
        env={**os.environ, "DATABASE_URL": engine.url.render_as_string(hide_password=False)},
    )
    try:
        assert await asyncio.wait_for(child.wait(), 15) == 73
    finally:
        if child.returncode is None:
            child.kill()
            await child.wait()
    second, sender = await next_recipient(session_maker)
    await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(seconds=1))
    assert second.templates_obj.calls == sender.count == 0
    for elapsed in (61, 121, 180):
        await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(seconds=elapsed))
        assert second.templates_obj.calls == sender.count == 0
    assert await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(seconds=181))
    assert sender.count == 1
    async with session_maker() as db:
        assert list(await db.scalars(select(Send.attempt_count).order_by(Send.id))) == [1, 1]
    await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(minutes=5))
    assert sender.count == 1


@pytest.mark.parametrize("recovery", ["heartbeat", "restart", "gap"])
async def test_live_publisher_has_time_to_reconnect_after_both_sessions_end(session_maker, monkeypatch, recovery):
    batch, _, _ = await authorize(session_maker)
    second, sender = await next_recipient(session_maker)
    async with session_maker() as db:
        rule = await db.scalar(select(Schedule.id).where(Schedule.source_batch_id == batch))
    # Isolate the generation under test; only the competing schedule is eligible.
    assert await stop_schedule(session_maker, batch_id=batch, schedule_id=rule, principal="ops")
    renewed = asyncio.Event()

    def renewed_registration(conn, cursor, statement, args, ctx, many):
        if "SET recover_after=" in statement and None in args and cursor.rowcount == 1:
            renewed.set()

    monkeypatch.setattr(cooldown, "HEARTBEAT_SECONDS", 0.1 if recovery == "heartbeat" else 3600, raising=False)
    event.listen(Engine, "after_cursor_execute", renewed_registration)
    try:
        async with cooldown.reserve_publication(session_maker, rule, NOW):
            async with session_maker() as db:
                token, gate, writer = (await db.execute(select(Pause.id, Pause.publisher_pid, Pause.witness_pid))).one()
            await disconnect(session_maker, (gate, writer))
            for elapsed in (1, 70, 140):
                await scheduler.run_due_once(
                    session_maker, transports=second, now=lambda: NOW + timedelta(seconds=elapsed)
                )
                assert sender.count == second.templates_obj.calls == 0
            if recovery == "heartbeat":
                async with asyncio.timeout(5):
                    await renewed.wait()
            elif recovery == "restart":
                # Model an observation from the previous postmaster without
                # restarting the shared test cluster.
                async with session_maker.begin() as db:
                    await db.execute(
                        update(Pause)
                        .where(Pause.id == token)
                        .values(recovery_server_started=text("pg_postmaster_start_time() - interval '1 second'"))
                    )
            elapsed = 300 if recovery == "gap" else 182
            await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(seconds=elapsed))
            assert sender.count == second.templates_obj.calls == 0
    finally:
        event.remove(Engine, "after_cursor_execute", renewed_registration)


@pytest.mark.parametrize("status", [200, 429])
async def test_postgres_recovery_retries_only_persistence_of_received_post(session_maker, monkeypatch, status):
    _, first, _ = await authorize(session_maker)
    second, sender = await next_recipient(session_maker)
    attempts, requests, victim = 0, [], None
    retrying, resume = asyncio.Event(), asyncio.Event()
    from altegio_bot.campaigns.easyweek_voucher_followup import send_ledger

    original = send_ledger.record_send_outcome

    async def record(*args, **kwargs):
        nonlocal attempts
        if kwargs.get("http_status") == status and not resume.is_set():
            attempts += 1
            if attempts == 3:
                retrying.set()
                await resume.wait()
            raise CannotConnectNowError("synthetic recovering postmaster")
        return await original(*args, **kwargs)

    async def reply(request):
        nonlocal victim
        requests.append(request.method)
        async with session_maker() as db:
            victim = await db.scalar(select(Pause.publisher_pid).where(Pause.publisher_pid.is_not(None)))
        return httpx.Response(
            status,
            headers={"Retry-After": "60"} if status == 429 else {},
            json={"messages": [{"id": "wamid.synthetic.reconnected"}]},
        )

    monkeypatch.setattr(send_ledger, "record_send_outcome", record)
    monkeypatch.setattr(cooldown, "PERSIST_RETRY_SECONDS", 0.01, raising=False)
    first.sender = lambda: meta_sender(reply)
    task = asyncio.create_task(scheduler.run_due_once(session_maker, transports=first, now=lambda: NOW))
    try:
        async with asyncio.timeout(5):
            event_wait = asyncio.create_task(retrying.wait())
            try:
                done, _ = await asyncio.wait((task, event_wait), return_when=asyncio.FIRST_COMPLETED)
                assert event_wait in done, "worker abandoned an observed response during PostgreSQL recovery"
            finally:
                event_wait.cancel()
            await disconnect(session_maker, (victim,))
            await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(seconds=1))
            assert sender.count == second.templates_obj.calls == 0
    finally:
        resume.set()
        await task
    async with session_maker() as db:
        row = (await db.execute(select(Send))).scalar_one()
        assert row.attempt_count == 1 and row.http_status == status and requests == ["POST"]
        if status == 200:
            assert row.provider_message_id == "wamid.synthetic.reconnected"


if __name__ == "__main__":
    asyncio.run(_crash_in_synthetic_post(int(sys.argv[1])))
