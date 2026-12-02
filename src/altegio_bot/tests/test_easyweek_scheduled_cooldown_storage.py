"""Provider backoff must survive local database and HTTP client lifecycle failures."""

import asyncio
from datetime import timedelta

import httpx
import pytest
from sqlalchemy import event, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from altegio_bot.campaigns.easyweek_voucher_delivery.delivery import VoucherDeliveryClient
from altegio_bot.campaigns.easyweek_voucher_followup import schedule_cooldown
from altegio_bot.campaigns.easyweek_voucher_followup import scheduled_dispatch as scheduler
from altegio_bot.campaigns.easyweek_voucher_followup.schedule import stop_schedule
from altegio_bot.models.models import EasyWeekVoucherFollowupSchedule as Schedule
from altegio_bot.models.models import EasyWeekVoucherFollowupSend as Send
from altegio_bot.tests.easyweek_voucher_followup_fixtures import NOW
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_easyweek_scheduled_read_admission import template_client


@pytest.mark.parametrize(("status", "restart"), [(429, True), (503, False)])
async def test_meta_post_result_and_pause_survive_sender_cleanup(session_maker, status, restart):
    first_batch, first, _ = await authorize(session_maker)
    _, second, second_sender = await authorize(session_maker, slots=[{"state": "delivered", "index": 3}])
    second.reader_obj.people = {1: 3}
    closing, release = asyncio.Event(), asyncio.Event()
    requests = []
    clock = NOW
    deadline = NOW + timedelta(hours=1)

    class DelayedCleanup(httpx.MockTransport):
        async def aclose(self):
            closing.set()
            await release.wait()

    def answer(request):
        requests.append(request.method)
        return httpx.Response(status, headers={"Retry-After": "3600"})

    first.sender = lambda: VoucherDeliveryClient(
        access_token="test", graph_url="https://meta.invalid", api_version="v19.0", transport=DelayedCleanup(answer)
    )
    async with asyncio.timeout(10), asyncio.TaskGroup() as tasks:
        worker = tasks.create_task(scheduler.run_due_once(session_maker, transports=first, now=lambda: clock))
        await closing.wait()
        async with session_maker() as db:
            at_close = await db.scalar(select(Schedule.cooldown_until).where(Schedule.source_batch_id == first_batch))
            outcome = (await db.execute(select(Send.http_status, Send.answered_at, Send.attempt_count))).one()
        clock += timedelta(seconds=5)
        if restart:
            worker.cancel()
            with pytest.raises(asyncio.CancelledError):
                await worker
            await scheduler.recover_stale_claims(session_maker, now=clock)
        assert await scheduler.run_due_once(session_maker, transports=second, now=lambda: clock)
        release.set()

    assert requests == ["POST"]
    assert second_sender.count == 0
    assert outcome == (status, NOW, 1)
    assert at_close == deadline
    async with session_maker() as db:
        assert (
            await db.scalar(select(Schedule.cooldown_until).where(Schedule.source_batch_id == first_batch)) == deadline
        )
    assert await scheduler.run_due_once(session_maker, transports=second, now=lambda: deadline)
    assert second_sender.count == 1


@pytest.mark.parametrize("state", ["active", "stopped", "longer_pause"])
async def test_get_pause_retries_only_local_write_after_transient_database_error(session_maker, engine, state):
    batch_id, first, first_sender = await authorize(session_maker)
    _, second, second_sender = await authorize(session_maker, slots=[{"state": "delivered", "index": 3}])
    second.reader_obj.people = {1: 3}
    requested = []
    writes = []
    clock = NOW
    deadline = NOW + timedelta(hours=1)
    expected = deadline + timedelta(hours=1) if state == "longer_pause" else deadline
    async with session_maker() as db:
        schedule_id = await db.scalar(select(Schedule.id).where(Schedule.source_batch_id == batch_id))

    def fail_first_update(connection, _cursor, statement, *_args):
        nonlocal clock
        if "UPDATE easyweek_voucher_followup_schedules SET cooldown_until" in statement:
            writes.append(connection.get_transaction())
            if len(writes) == 1:
                clock += timedelta(seconds=4)
                raise OperationalError(None, None, ConnectionRefusedError())

    async def answer(request):
        requested.append(request.method)
        if state == "stopped":
            assert await stop_schedule(session_maker, batch_id=batch_id, schedule_id=schedule_id, principal="ops")
        if state == "longer_pause":
            async with session_maker.begin() as db:
                await schedule_cooldown.extend(db, schedule_id, expected)
        event.listen(engine.sync_engine, "before_cursor_execute", fail_first_update)
        return httpx.Response(503, headers={"Retry-After": "3600"})

    async with template_client(answer) as client:
        first.templates_obj = client
        try:
            assert await scheduler.run_due_once(session_maker, transports=first, now=lambda: clock)
        finally:
            if event.contains(engine.sync_engine, "before_cursor_execute", fail_first_update):
                event.remove(engine.sync_engine, "before_cursor_execute", fail_first_update)
    assert len(writes) >= 2 and writes[0] is not writes[1]
    assert requested == ["GET"] and first_sender.count == 0
    async with session_maker() as db:
        rule = await db.get(Schedule, schedule_id)
        assert rule.cooldown_until == expected
        assert (rule.stopped_at is not None) == (state == "stopped")
    assert await scheduler.run_due_once(session_maker, transports=second, now=lambda: deadline - timedelta(seconds=1))
    assert second_sender.count == 0


async def test_lost_post_commit_acknowledgement_repeats_only_local_accounting(session_maker):
    _, first, _ = await authorize(session_maker)
    _, second, second_sender = await authorize(session_maker, slots=[{"state": "delivered", "index": 3}])
    second.reader_obj.people = {1: 3}
    requests, commits = [], []
    clock = NOW

    def lose_first_ack(session):
        nonlocal clock
        commits.append(session)
        if len(commits) == 1:
            clock += timedelta(seconds=4)
            raise OperationalError(None, None, ConnectionResetError())

    def answer(request):
        requests.append(request.method)
        event.listen(Session, "after_commit", lose_first_ack)
        return httpx.Response(429)

    first.sender = lambda: VoucherDeliveryClient(
        access_token="test",
        graph_url="https://meta.invalid",
        api_version="v19.0",
        transport=httpx.MockTransport(answer),
    )
    try:
        assert await scheduler.run_due_once(session_maker, transports=first, now=lambda: clock)
    finally:
        if event.contains(Session, "after_commit", lose_first_ack):
            event.remove(Session, "after_commit", lose_first_ack)
    assert requests == ["POST"] and len(commits) == 2 and commits[0] is not commits[1]
    async with session_maker() as db:
        assert (
            await db.scalar(select(Schedule.cooldown_until).order_by(Schedule.id).limit(1))
            == NOW + scheduler.RECHECK_INTERVAL
        )
        assert (await db.execute(select(Send.http_status, Send.answered_at, Send.attempt_count))).one() == (429, NOW, 1)
    assert await scheduler.run_due_once(session_maker, transports=second, now=lambda: clock)
    assert second_sender.count == 0
