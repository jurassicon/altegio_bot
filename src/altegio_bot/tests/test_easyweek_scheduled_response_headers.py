"""Provider backoff belongs to the received headers even when the pool or response body fails."""

import asyncio
import contextlib
import gzip
import time
import zlib
from contextlib import AsyncExitStack
from datetime import timedelta
from email.utils import format_datetime

import httpx
import pytest
import respx
from sqlalchemy import event, func, select, text, update
from sqlalchemy.engine import Engine
from sqlalchemy.exc import OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from altegio_bot import easyweek_client
from altegio_bot.campaigns.easyweek_voucher_delivery import delivery
from altegio_bot.campaigns.easyweek_voucher_delivery.delivery import VoucherDeliveryClient
from altegio_bot.campaigns.easyweek_voucher_followup import callbacks, schedule_cooldown
from altegio_bot.campaigns.easyweek_voucher_followup import scheduled_dispatch as scheduler
from altegio_bot.campaigns.easyweek_voucher_followup.schedule import KARLSRUHE_ZONE, stop_schedule
from altegio_bot.easyweek_client import EasyWeekClient
from altegio_bot.models.models import EasyWeekVoucherFollowupCallback as Callback
from altegio_bot.models.models import EasyWeekVoucherFollowupPause as Pause
from altegio_bot.models.models import EasyWeekVoucherFollowupSchedule as Schedule
from altegio_bot.models.models import EasyWeekVoucherFollowupSend as Send
from altegio_bot.ops import voucher_followup as followup_ops
from altegio_bot.ops import voucher_followup as ops
from altegio_bot.tests.easyweek_voucher_followup_fixtures import NOW
from altegio_bot.tests.test_easyweek_scheduled_evidence_order import enqueue
from altegio_bot.tests.test_easyweek_scheduled_execution import authorize, authorize_next_voucher, reports
from altegio_bot.tests.test_easyweek_scheduled_execution import synthetic as synthetic
from altegio_bot.tests.test_easyweek_scheduled_read_admission import template_client
from altegio_bot.tests.test_whatsapp_consent_ledger import CaptureProvider, _process
from altegio_bot.workers import easyweek_voucher_followup_worker as worker


def meta_sender(handler):
    return VoucherDeliveryClient(
        access_token="test",
        graph_url="https://meta.invalid",
        api_version="v19.0",
        transport=httpx.MockTransport(handler),
    )


def gzip_with_header_checksum(plain, *, corrupt=False):
    member = gzip.compress(plain)
    header = member[:3] + bytes([member[3] | 0x02]) + member[4:10]
    checksum = (zlib.crc32(header) & 0xFFFF) ^ int(corrupt)
    return header + checksum.to_bytes(2, "little") + member[10:]


@pytest.mark.parametrize(
    ("encoding", "received", "accepted"),
    [
        ("gzip", "complete", True),
        ("gzip", "http_truncated", False),
        ("gzip", "missing_trailer", False),
        ("gzip", "bad_checksum", False),
        ("gzip", "two_members", True),
        ("gzip", "header_checksum", True),
        ("gzip", "bad_header_checksum", False),
        ("gzip", "reserved_flag", False),
        ("gzip", "bad_compressed_body", False),
        ("gzip", "bad_second_header", False),
        ("gzip", "bad_second_trailer", False),
        ("deflate", "complete", True),
        ("deflate", "raw", True),
        ("deflate", "missing_trailer", False),
        ("identity", "complete", True),
    ],
)
async def test_scheduled_post_checks_the_complete_encoded_response(session_maker, encoding, received, accepted):
    _, carrier, _ = await authorize(session_maker)
    message_id = "wamid.encoded"
    plain = b'{"messages":[{"id":"wamid.encoded"}]}'
    wire = gzip.compress(plain) if encoding == "gzip" else zlib.compress(plain)
    if encoding == "identity":
        wire = plain
    if received == "raw":
        wire = zlib.compress(plain, wbits=-zlib.MAX_WBITS)
    if received in {"header_checksum", "bad_header_checksum"}:
        wire = gzip_with_header_checksum(plain, corrupt=received == "bad_header_checksum")
    if received == "reserved_flag":
        wire = wire[:3] + bytes([wire[3] | 0x20]) + wire[4:]
    if received == "bad_compressed_body":
        wire = wire[:10] + bytes([wire[10] | 0x07]) + wire[11:]  # reserved DEFLATE block type
    if received == "two_members":
        wire = gzip_with_header_checksum(plain[:10]) + gzip_with_header_checksum(plain[10:])
    if received in {"bad_second_header", "bad_second_trailer"}:
        # Even when the first member contains the entire ID, both must be intact.
        wire = gzip_with_header_checksum(plain) + gzip_with_header_checksum(
            b"\n", corrupt=received == "bad_second_header"
        )
        if received == "bad_second_trailer":
            wire = wire[:-4]
    if received == "bad_checksum":
        wire = wire[:-8] + bytes([wire[-8] ^ 1]) + wire[-7:]
    original_size = len(wire)
    if received in {"http_truncated", "missing_trailer"}:
        wire = wire[:-8] if encoding == "gzip" else wire[:-4]
    declared = original_size if received == "http_truncated" else len(wire)
    requests = []

    async def respond(reader, writer):
        head = (await reader.readuntil(b"\r\n\r\n")).decode("ascii").split("\r\n")
        headers = dict(line.lower().split(": ", 1) for line in head[1:] if line)
        await reader.readexactly(int(headers["content-length"]))
        requests.append((head[0].split()[0], headers["accept-encoding"]))
        writer.write(
            f"HTTP/1.1 200 OK\r\nContent-Encoding: {encoding}\r\n"
            f"Content-Length: {declared}\r\nConnection: close\r\n\r\n".encode("ascii")
            + wire
        )
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    async with await asyncio.start_server(respond, "127.0.0.1", 0) as server:
        endpoint = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        carrier.sender = lambda: VoucherDeliveryClient(access_token="test", graph_url=endpoint, api_version="v19.0")
        with respx.mock() as router:
            router.post(url__startswith=endpoint + "/").pass_through()
            assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
            await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW + timedelta(minutes=6))

    assert len(requests) == 1
    method, negotiated = requests[0]
    assert method == "POST"
    assert encoding == "identity" or encoding in negotiated
    async with session_maker() as db:
        result = (
            await db.execute(select(Send.status, Send.http_status, Send.provider_message_id, Send.attempt_count))
        ).one()
    assert result == ("accepted" if accepted else "unknown", 200, message_id if accepted else None, 1)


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


@pytest.mark.parametrize("method", ["GET", "POST"])
async def test_other_pool_cannot_send_while_received_pause_is_being_saved(session_maker, engine, monkeypatch, method):
    batch, first, _ = await authorize(session_maker)
    second, second_sender = await next_recipient(session_maker)
    async with session_maker() as db:
        schedule_id = await db.scalar(select(Schedule.id).where(Schedule.source_batch_id == batch))

    limited = create_async_engine(
        engine.url,
        pool_size=1,
        max_overflow=0,
        pool_timeout=1,
        connect_args={"server_settings": {"application_name": "test_shared_pause_worker"}},
    )
    connections = text("SELECT xact_start FROM pg_stat_activity WHERE application_name = 'test_shared_pause_worker'")
    first_sessions = async_sessionmaker(limited, expire_on_commit=False)
    occupied, accounting, timed_out, release = (asyncio.Event() for _ in range(4))
    pool = limited.sync_engine.pool
    checkout = pool._do_get

    def observe_checkout():
        if occupied.is_set():
            accounting.set()
        try:
            return checkout()
        except PoolTimeout:
            timed_out.set()
            raise

    monkeypatch.setattr(pool, "_do_get", observe_checkout)

    async def occupy():
        async with limited.connect():
            occupied.set()
            await release.wait()

    async def throttled(request):
        async with session_maker() as db:
            running = (await db.scalars(connections)).all()
            assert running and all(start is None for start in running)
        if method == "GET":
            assert await stop_schedule(session_maker, batch_id=batch, schedule_id=schedule_id, principal="ops")
        tasks.create_task(occupy())
        await occupied.wait()
        return httpx.Response(429, headers={"Retry-After": "3600"})

    try:
        async with asyncio.timeout(15), AsyncExitStack() as clients, asyncio.TaskGroup() as tasks:
            if method == "GET":
                first.templates_obj = await clients.enter_async_context(template_client(throttled))
            else:
                first.sender = lambda: meta_sender(throttled)
            tasks.create_task(scheduler.run_due_once(first_sessions, transports=first, now=lambda: NOW))
            # This checkout happens *after* the first worker received the response.
            await accounting.wait()
            await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(seconds=1))
            await timed_out.wait()
            release.set()
    finally:
        await limited.dispose()

    assert second_sender.count == 0
    async with session_maker() as db:
        assert (await db.scalars(connections)).all() == []
        assert (await db.get(Schedule, schedule_id)).cooldown_until == NOW + timedelta(hours=1)
    assert await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(hours=1))
    assert second_sender.count == 1


@pytest.mark.parametrize("method", ["GET", "POST"])
async def test_pause_publication_fences_admission_before_commit_and_across_rollback(
    session_maker, engine, monkeypatch, method
):
    batch, first, _ = await authorize(session_maker)
    second, sender = await next_recipient(session_maker)
    separate_pool = create_async_engine(engine.url, pool_size=1, max_overflow=0)
    first_sessions = async_sessionmaker(separate_pool, expire_on_commit=False)
    async with session_maker() as db:
        rule = await db.scalar(select(Schedule.id).where(Schedule.source_batch_id == batch))

    written, rollback, retrying, finish_retry = (asyncio.Event() for _ in range(4))
    attempts = 0
    extend = schedule_cooldown.extend

    async def interrupt_write(session, schedule_id, deadline):
        nonlocal attempts
        assert schedule_id == rule
        attempts += 1
        if attempts == 1:
            await extend(session, schedule_id, deadline)
            written.set()
            await rollback.wait()
            raise OperationalError(None, None, ConnectionResetError("synthetic transaction rollback"))
        if attempts == 2:
            # The first transaction is gone. The deadline is still invisible to other sessions.
            retrying.set()
            await finish_retry.wait()
        await extend(session, schedule_id, deadline)

    monkeypatch.setattr(schedule_cooldown, "extend", interrupt_write)

    async def limited(request):
        if method == "GET":
            assert await stop_schedule(session_maker, batch_id=batch, schedule_id=rule, principal="ops")
        return httpx.Response(429, headers={"Retry-After": "3600"})

    async def check_other_worker():
        async with session_maker() as db:
            assert (await db.get(Schedule, rule)).cooldown_until is None
        await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(seconds=1))
        assert sender.count == 0

    try:
        async with asyncio.timeout(15), AsyncExitStack() as clients, asyncio.TaskGroup() as tasks:
            if method == "GET":
                first.templates_obj = await clients.enter_async_context(template_client(limited))
            else:
                first.sender = lambda: meta_sender(limited)
            tasks.create_task(scheduler.run_due_once(first_sessions, transports=first, now=lambda: NOW))
            try:
                await written.wait()
                await check_other_worker()
                rollback.set()
                await retrying.wait()
                await check_other_worker()
            finally:
                rollback.set()
                finish_retry.set()
    finally:
        await separate_pool.dispose()
    async with session_maker() as db:
        assert (await db.get(Schedule, rule)).cooldown_until == NOW + timedelta(hours=1)
    assert await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(hours=1))
    assert sender.count == 1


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


@pytest.mark.parametrize("broken_close", [False, True])
async def test_complete_accepted_body_survives_release_and_binds_failure(session_maker, monkeypatch, broken_close):
    monkeypatch.setattr(callbacks, "utcnow", lambda: NOW)
    _, carrier, _ = await authorize(session_maker)
    message_id = "wamid.complete"
    content = b'{"messages":[{"id":"wamid.complete"}]}'
    calls = []
    stream_events = []

    class CompleteBody(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield content[:9]
            yield content[9:]
            stream_events.append("eof")

        async def aclose(self):
            stream_events.append("close")
            if broken_close:
                raise httpx.CloseError("release failed")

    async def answer(request):
        calls.append(request.method)
        event = await enqueue(session_maker, monkeypatch, message_id, "failed")
        await _process(session_maker, CaptureProvider(), event)
        return httpx.Response(200, headers={"Content-Length": str(len(content))}, stream=CompleteBody())

    carrier.sender = lambda: meta_sender(answer)
    assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    _, subsequent, sender = await authorize_next_voucher(session_maker)
    assert await scheduler.run_due_once(session_maker, transports=subsequent, now=lambda: NOW + timedelta(seconds=1))
    async with session_maker() as db:
        assert (await db.execute(select(Send.status, Send.provider_message_id, Send.attempt_count))).all() == [
            ("failed", message_id, 1)
        ]
    assert calls == ["POST"] and sender.count == 0
    assert stream_events == ["eof", "close"]


@pytest.mark.parametrize(
    ("body", "extra_octets"),
    [(b'{"messages":[{"id":"wamid.prefix"}]}', 7), (b'{"messages":[{}]}', 0)],
)
async def test_only_complete_and_attributable_200_can_be_accepted(session_maker, body, extra_octets):
    _, carrier, _ = await authorize(session_maker)
    calls = []

    class ReceivedBody(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield body

    def answer(request):
        calls.append(request.method)
        return httpx.Response(200, headers={"Content-Length": str(len(body) + extra_octets)}, stream=ReceivedBody())

    carrier.sender = lambda: meta_sender(answer)
    assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW)
    async with session_maker() as db:
        assert (
            await db.execute(select(Send.status, Send.http_status, Send.provider_message_id, Send.attempt_count))
        ).one() == ("unknown", 200, None, 1)
    assert calls == ["POST"]


@pytest.mark.parametrize(
    ("header", "broken_close", "seconds"), [(None, True, 300), (None, False, 300), ("3600", True, 3600)]
)
async def test_template_429_publishes_fallback_before_closing(session_maker, header, broken_close, seconds):
    batch, first, first_sender = await authorize(session_maker)
    second, next_sender = await next_recipient(session_maker)
    deadline = NOW + timedelta(seconds=seconds)
    seen_at_close = []

    class ThrottledBody(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b"{}"

        async def aclose(self):
            async with session_maker() as db:
                seen_at_close.append(
                    await db.scalar(select(Schedule.cooldown_until).where(Schedule.source_batch_id == batch))
                )
            if broken_close:
                raise httpx.CloseError("release failed")

    def answer(request):
        return httpx.Response(429, headers={"Retry-After": header} if header else {}, stream=ThrottledBody())

    async with template_client(answer) as first.templates_obj:
        assert await scheduler.run_due_once(session_maker, transports=first, now=lambda: NOW)
    assert await scheduler.run_due_once(session_maker, transports=second, now=lambda: NOW + timedelta(seconds=1))
    assert seen_at_close == [deadline]
    assert first_sender.count == next_sender.count == 0
    # Stop the first schedule so that the next eligible tick visits the independent customer.
    async with session_maker() as db:
        first_id = await db.scalar(select(Schedule.id).where(Schedule.source_batch_id == batch))
    await stop_schedule(session_maker, batch_id=batch, schedule_id=first_id, principal="ops")
    assert await scheduler.run_due_once(session_maker, transports=second, now=lambda: deadline)
    assert next_sender.count == 1


@pytest.mark.parametrize("answered", [429, 503, "timeout"])
async def test_cancellation_while_saving_the_pause_keeps_the_whole_observed_answer(
    session_maker, answered, ui_client, monkeypatch
):
    """A cancelled task still accounts for the response that spent the attempt.

    The deadline, the HTTP status the provider actually returned, the moment it
    was read and the one attempt are all facts by the time the shared pause is
    being written, and only that local write may repeat. A request that produced
    no answer has no status and no deadline to keep, and says so.
    """
    batch, carrier, _ = await authorize(session_maker)
    saving, release = asyncio.Event(), asyncio.Event()
    requests = []

    def barrier(connection, cursor, statement, params, context, many):
        if statement.startswith("UPDATE easyweek_voucher_followup_pauses SET cooldown_until=") and not saving.is_set():
            saving.set()
            connection.connection.dbapi_connection.run_async(lambda driver: release.wait())

    async def reply(request):
        requests.append(request.method)
        if answered == "timeout":
            raise httpx.ReadTimeout("synthetic timeout with no response", request=request)
        return httpx.Response(answered, headers={"Retry-After": "60"})

    carrier.sender = lambda: meta_sender(reply)
    event.listen(Engine, "after_cursor_execute", barrier)
    task = asyncio.create_task(scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW))
    try:
        async with asyncio.timeout(20):
            if answered == "timeout":
                assert await task
            else:
                await saving.wait()
                task.cancel()
                release.set()
                with pytest.raises(asyncio.CancelledError):
                    await task
    finally:
        release.set()
        event.remove(Engine, "after_cursor_execute", barrier)
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task
    assert requests == ["POST"]
    async with session_maker() as db:
        row = (await db.execute(select(Send))).scalar_one()
        pause = await db.scalar(select(func.max(Pause.cooldown_until)))
    assert (row.status, row.attempt_count, row.provider_message_id) == ("unknown", 1, None)
    if answered == "timeout":
        assert (row.http_status, pause) == (None, None)
    else:
        assert (row.http_status, row.answered_at, pause) == (answered, NOW, NOW + timedelta(seconds=60))

    # The operator must be able to tell a real HTTP response from a spent,
    # unanswered attempt even after the scheduler's ordinary recovery pass.
    await scheduler.recover_stale_claims(session_maker, now=NOW + timedelta(days=1))
    monkeypatch.setattr(ops, "SessionLocal", session_maker)
    response = await ui_client.get(
        f"/ops/voucher-mailings/{batch}/followup/status", headers={"X-Ops-Schedule-View": "1"}
    )
    assert response.is_success
    report = response.json()
    (position,) = report["schedules"][0]["rows"]
    assert (position["attempts"], position["outcome"], position["reason_code"]) == (
        1,
        "unknown",
        "followup_meta_unknown",
    )
    if answered == "timeout":
        assert (position["http_status"], position["http_response_at"]) == (None, None)
        assert "HTTP-ответ не зафиксирован" in report["schedules_html"]
    else:
        assert (position["http_status"], position["http_response_at"]) == (answered, "2026-10-01T12:00:00+02:00")
        assert f"HTTP {answered} · 2026-10-01T12:00:00+02:00" in report["schedules_html"]


@pytest.mark.parametrize("answered", ["200_incomplete", "503_no_delay", "before_headers"])
async def test_cancellation_after_the_status_line_keeps_the_known_answer(
    session_maker, monkeypatch, ui_client, answered
):
    """A cancellation while the body is still arriving cannot erase the answer.

    The status line and the moment it was read belong to the one spent attempt.
    Without a proven message ID the outcome is unknown either way, the POST is
    never repeated, and the cancellation still reaches the caller once those
    facts are durable. A cancellation before any answer has nothing to keep.
    """
    batch, carrier, _ = await authorize(session_maker)
    answered_headers, reading, stalled = asyncio.Event(), asyncio.Event(), asyncio.Event()
    requests = []
    body = b'{"messages":[{"id":"wamid.cancelled"}]}'

    # The status line is parsed before the body is iterated, so this is the
    # proof that the answer is known and its body is still outstanding.
    iterate = delivery._BodyWithDeferredClose.__aiter__

    def observed(self):
        reading.set()
        return iterate(self)

    monkeypatch.setattr(delivery._BodyWithDeferredClose, "__aiter__", observed)

    async def respond(reader, writer):
        head = (await reader.readuntil(b"\r\n\r\n")).decode("ascii").split("\r\n")
        headers = dict(line.lower().split(": ", 1) for line in head[1:] if line)
        await reader.readexactly(int(headers["content-length"]))
        requests.append(head[0].split()[0])
        if answered != "before_headers":
            status = "200 OK" if answered == "200_incomplete" else "503 Service Unavailable"
            writer.write(
                f"HTTP/1.1 {status}\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode("ascii")
                + body[:10]
            )
            await writer.drain()
        answered_headers.set()
        await stalled.wait()
        writer.close()

    async with await asyncio.start_server(respond, "127.0.0.1", 0) as server:
        endpoint = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        carrier.sender = lambda: VoucherDeliveryClient(access_token="test", graph_url=endpoint, api_version="v19.0")
        with respx.mock() as router:
            router.post(url__startswith=endpoint + "/").pass_through()
            task = asyncio.create_task(scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW))
            try:
                async with asyncio.timeout(20):
                    await (answered_headers if answered == "before_headers" else reading).wait()
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
            finally:
                stalled.set()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task

    assert requests == ["POST"]
    async with session_maker() as db:
        before = (await db.execute(select(Send.status, Send.http_status, Send.attempt_count))).one()
    known = None if answered == "before_headers" else int(answered.split("_")[0])
    assert before._tuple() == (("claimed" if known is None else "unknown"), known, 1)

    # Recovery never repeats the POST and leaves an honest unknown outcome.
    await scheduler.recover_stale_claims(session_maker, now=NOW + timedelta(minutes=11))
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: NOW + timedelta(minutes=11))
    assert requests == ["POST"]
    async with session_maker() as db:
        row = (await db.execute(select(Send))).scalar_one()
        pause = await db.scalar(select(func.max(Pause.cooldown_until)))
        schedule_pause = await db.scalar(select(func.max(Schedule.cooldown_until)))
    assert (row.status, row.http_status, row.attempt_count, row.provider_message_id) == ("unknown", known, 1, None)
    assert (row.answered_at is not None) == (known is not None)
    assert pause is None and schedule_pause is None

    monkeypatch.setattr(followup_ops, "SessionLocal", session_maker)
    response = await ui_client.get(
        f"/ops/voucher-mailings/{batch}/followup/status", headers={"X-Ops-Schedule-View": "1"}
    )
    assert response.is_success
    (schedule,) = response.json()["schedules"]
    (reported,) = schedule["rows"]
    assert (reported["status"], reported["attempts"]) == ("attempted", 1)
    assert schedule["attempts"] == 1


@pytest.mark.parametrize(
    ("answered", "delay"),
    [("200_incomplete", None), ("503_no_delay", None), ("503_short_delay", 2), ("before_headers", None)],
)
async def test_the_response_time_is_the_moment_the_status_line_arrived(
    session_maker, monkeypatch, ui_client, answered, delay
):
    """Seventeen seconds between the status line and everything that follows it.

    Reading the body, the cancellation that interrupts it, closing the client
    and writing the row all happen later, and none of them is when the provider
    answered. The ledger, Ops and the pause a Retry-After is measured from take
    the moment the transport read the status line; an answer that never arrived
    has no moment to keep, and no short delay is pushed out by the wait.
    """
    batch, carrier, _ = await authorize(session_maker)
    clock, late = [NOW], NOW + timedelta(seconds=17)
    answered_headers, reading, stalled = asyncio.Event(), asyncio.Event(), asyncio.Event()
    requests = []
    body = b'{"messages":[{"id":"wamid.timed"}]}'

    def after_the_status_line():
        # The client has timed the answer by now. The body, the cleanup and the
        # accounting write all belong to a later instant than the answer does.
        clock[0] = late

    iterate = delivery._BodyWithDeferredClose.__aiter__

    def observed(self):
        after_the_status_line()
        reading.set()
        return iterate(self)

    parse = delivery._parse_retry_after

    def parsed(value, **resolution):
        after_the_status_line()
        return parse(value, **resolution)

    monkeypatch.setattr(delivery._BodyWithDeferredClose, "__aiter__", observed)
    monkeypatch.setattr(delivery, "_parse_retry_after", parsed)

    async def respond(reader, writer):
        head = (await reader.readuntil(b"\r\n\r\n")).decode("ascii").split("\r\n")
        headers = dict(line.lower().split(": ", 1) for line in head[1:] if line)
        await reader.readexactly(int(headers["content-length"]))
        requests.append(head[0].split()[0])
        if answered != "before_headers":
            status = "200 OK" if answered == "200_incomplete" else "503 Service Unavailable"
            throttle = f"Retry-After: {delay}\r\n" if delay else ""
            writer.write(
                f"HTTP/1.1 {status}\r\n{throttle}Content-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode("ascii")
                + body[:10]
            )
            await writer.drain()
        answered_headers.set()
        await stalled.wait()
        writer.close()

    async with await asyncio.start_server(respond, "127.0.0.1", 0) as server:
        endpoint = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        carrier.sender = lambda: VoucherDeliveryClient(access_token="test", graph_url=endpoint, api_version="v19.0")
        with respx.mock() as router:
            router.post(url__startswith=endpoint + "/").pass_through()
            task = asyncio.create_task(scheduler.run_due_once(session_maker, transports=carrier, now=lambda: clock[0]))
            try:
                async with asyncio.timeout(20):
                    if delay:
                        # A throttled answer is complete at its status line.
                        assert await task
                    else:
                        await (answered_headers if answered == "before_headers" else reading).wait()
                        task.cancel()
                        with pytest.raises(asyncio.CancelledError):
                            await task
            finally:
                stalled.set()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task

    assert requests == ["POST"]
    known = None if answered == "before_headers" else int(answered.split("_")[0])
    async with session_maker() as db:
        row = (await db.execute(select(Send))).scalar_one()
    assert (row.http_status, row.attempt_count, row.provider_message_id) == (known, 1, None)
    assert row.answered_at == (None if known is None else NOW)
    if known is None:
        assert row.status == "claimed"
        await scheduler.recover_stale_claims(session_maker, now=late + timedelta(minutes=11))

    # Nothing repeats the POST, and the deadline is measured from the answer.
    assert not await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: late + timedelta(minutes=11))
    assert requests == ["POST"]
    async with session_maker() as db:
        row = (await db.execute(select(Send))).scalar_one()
        pause = await db.scalar(select(func.max(Pause.cooldown_until)))
        schedule_pause = await db.scalar(select(func.max(Schedule.cooldown_until)))
    assert (row.status, row.http_status, row.attempt_count) == ("unknown", known, 1)
    assert row.answered_at == (None if known is None else NOW)
    expected = NOW + timedelta(seconds=delay) if delay else None
    assert pause == schedule_pause == expected

    monkeypatch.setattr(followup_ops, "SessionLocal", session_maker)
    response = await ui_client.get(
        f"/ops/voucher-mailings/{batch}/followup/status", headers={"X-Ops-Schedule-View": "1"}
    )
    assert response.is_success
    (schedule,) = response.json()["schedules"]
    (reported,) = schedule["rows"]
    assert (reported["status"], reported["attempts"], reported["http_status"]) == ("attempted", 1, known)
    assert reported["http_response_at"] == (None if known is None else NOW.astimezone(KARLSRUHE_ZONE).isoformat())


class _ParseClock:
    """``_parse_retry_after``'s own fallback clock, under the test's control."""

    def __init__(self, reading):
        self._reading = reading

    def __getattr__(self, name):
        return getattr(time, name)

    def time(self):
        return self._reading().timestamp()


@pytest.mark.parametrize(
    ("status", "header"),
    [(429, "http_date"), (429, "delta_seconds"), (503, "http_date"), (429, "past_http_date")],
    ids=["429_http_date", "429_delta_seconds", "503_with_a_delay", "429_expired_date"],
)
async def test_the_pause_keeps_the_absolute_moment_the_header_named(
    session_maker, monkeypatch, ui_client, status, header
):
    """A ``Retry-After`` date is an instant, not a delay from whenever it is read.

    The status line arrives at 10:00:00 and the header is parsed seventeen
    seconds later. Resolved against that later reading and then counted from
    the answer, the minute the provider named became forty-three seconds, and
    the next position went back to a throttled key at 10:00:50. One reading of
    the clock answers both questions, so the pause ends at the moment the
    provider actually named — exclusively, and a date already past still names
    no moment at all.
    """
    _, carrier, _ = await authorize(session_maker)
    clock = [NOW]
    deadline = NOW + timedelta(seconds=60)
    blocked = header != "past_http_date"
    requests = []
    parse = delivery._parse_retry_after

    def parsed(value, **resolution):
        # Everything after the status line happens at the later instant.
        clock[0] = NOW + timedelta(seconds=17)
        return parse(value, **resolution)

    monkeypatch.setattr(easyweek_client, "time", _ParseClock(lambda: clock[0]))
    monkeypatch.setattr(delivery, "_parse_retry_after", parsed)
    sent = {
        "http_date": format_datetime(deadline, usegmt=True),
        "delta_seconds": "60",
        "past_http_date": format_datetime(NOW - timedelta(seconds=60), usegmt=True),
    }[header]

    async def throttled(request):
        requests.append(request.method)
        return httpx.Response(status, headers={"Retry-After": sent})

    carrier.sender = lambda: meta_sender(throttled)
    assert await scheduler.run_due_once(session_maker, transports=carrier, now=lambda: clock[0])
    async with session_maker() as db:
        row = (await db.execute(select(Send))).scalar_one()
        pause = await db.scalar(select(func.max(Pause.cooldown_until)))
        schedule_pause = await db.scalar(select(func.max(Schedule.cooldown_until)))
    assert (row.http_status, row.attempt_count, row.answered_at) == (status, 1, NOW)
    assert pause == schedule_pause == (deadline if blocked else NOW)

    # The next position is held to that moment, and released by it.
    _, subsequent, _ = await authorize_next_voucher(session_maker)

    async def answers(request):
        requests.append(request.method)
        return httpx.Response(200, json={"messages": [{"id": "wamid.after.the.pause"}]})

    subsequent.sender = lambda: meta_sender(answers)
    clock[0] = NOW + timedelta(seconds=50)
    assert await scheduler.run_due_once(session_maker, transports=subsequent, now=lambda: clock[0])
    assert requests == (["POST"] if blocked else ["POST", "POST"])
    if blocked:
        clock[0] = deadline
        assert await scheduler.run_due_once(session_maker, transports=subsequent, now=lambda: clock[0])
    assert requests == ["POST", "POST"]
    async with session_maker() as db:
        assert sorted(await db.scalars(select(Send.status))) == ["accepted", "unknown"]


@pytest.mark.parametrize("answered", ["complete", "legacy_rows", "after_the_headers", "before_the_headers"])
async def test_a_local_binding_is_stamped_after_the_event_it_binds(session_maker, monkeypatch, ui_client, answered):
    """The answer is the provider's moment; the binding is this process's own.

    The status line arrives at 10:00:00, a signed ``failed`` with no Meta time
    reaches the inbox at 10:00:17, and the body that finally supplies the
    message ID follows it. The ledger and Ops keep 10:00:00 as the response
    time, while the projection written when that ID arrived is stamped when it
    was written: a local write cannot precede the event it is about. Rows an
    older release left, where the two instants were the same one, still
    identify their own binding, and nothing rewrites them.
    """
    batch, carrier, _ = await authorize(session_maker)
    message_id = "wamid.bound.late"
    clock, late = [NOW], NOW + timedelta(seconds=17)
    content = b'{"messages":[{"id":"wamid.bound.late"}]}'
    monkeypatch.setattr(callbacks, "utcnow", lambda: clock[0])
    arrived = []

    class BodyAfterTheCallback(httpx.AsyncByteStream):
        async def __aiter__(self):
            # In order: the clock moves past the status line, the signed
            # callback lands, and only then does the body arrive.
            clock[0] = late
            event_id = await enqueue(session_maker, monkeypatch, message_id, "failed", event_at=None)
            await _process(session_maker, CaptureProvider(), event_id)
            arrived.append(event_id)
            if answered == "after_the_headers":
                raise asyncio.CancelledError
            yield content

        async def aclose(self):
            return None

    async def reply(request):
        if answered == "before_the_headers":
            raise asyncio.CancelledError
        return httpx.Response(200, headers={"Content-Length": str(len(content))}, stream=BodyAfterTheCallback())

    carrier.sender = lambda: meta_sender(reply)
    run = scheduler.run_due_once(session_maker, transports=carrier, now=lambda: clock[0])
    if answered in ("before_the_headers", "after_the_headers"):
        with pytest.raises(asyncio.CancelledError):
            await run
    else:
        assert await run

    known = None if answered == "before_the_headers" else 200
    bound = answered in ("complete", "legacy_rows")
    async with session_maker() as db:
        row = (await db.execute(select(Send))).scalar_one()
        fact = await db.scalar(select(Callback).where(Callback.provider_message_id == message_id))
    assert (row.http_status, row.attempt_count) == (known, 1)
    assert row.answered_at == (None if known is None else NOW)
    if known is None:
        assert not arrived and row.status == "claimed" and fact is None
        await scheduler.recover_stale_claims(session_maker, now=late + timedelta(minutes=11))
    else:
        # The local write belongs to this process's clock, never the provider's.
        assert arrived and row.updated_at >= late
    if bound:
        assert (row.provider_message_id, row.status) == (message_id, "failed")
        assert fact.event_at is None and fact.observed_at == late
        assert fact.match_state == "confirmed" and fact.evidence["awaiting_binding"] is True
        assert fact.updated_at == row.failed_at >= fact.observed_at
    elif known is not None:
        assert fact.match_state == "unmatched" and row.provider_message_id is None

    monkeypatch.setattr(followup_ops, "SessionLocal", session_maker)
    response = await ui_client.get(
        f"/ops/voucher-mailings/{batch}/followup/status", headers={"X-Ops-Schedule-View": "1"}
    )
    assert response.is_success
    (reported,) = response.json()["schedules"][0]["rows"]
    assert reported["http_status"] == known
    assert reported["http_response_at"] == (None if known is None else NOW.astimezone(KARLSRUHE_ZONE).isoformat())
    if not bound:
        return

    if answered == "legacy_rows":
        # An older release stamped the answer and the binding with one instant.
        async with session_maker.begin() as db:
            await db.execute(update(Send).where(Send.id == row.id).values(answered_at=row.failed_at))
    _, subsequent, sender = await authorize_next_voucher(session_maker)
    assert await scheduler.run_due_once(session_maker, transports=subsequent, now=lambda: late + timedelta(seconds=1))
    assert sender.count == 0
    states, _ = await reports(session_maker)
    assert states[-1] == ("excluded", "followup_serious_delivery_failure")
