"""Provider backoff shared by every automatic Karlsruhe follow-up."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from sqlalchemy import delete, func, insert, or_, select, text, update
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

from altegio_bot.models.models import EasyWeekVoucherFollowupPause as Pause
from altegio_bot.models.models import EasyWeekVoucherFollowupSchedule as Schedule

ADMISSION_LOCK = "ew_scheduled_karlsruhe_reads"
PUBLICATION_LOCK = "ew_scheduled_karlsruhe_publication"
RECHECK_INTERVAL = timedelta(minutes=5)
PublishPause = Callable[[datetime], Awaitable[None]]


async def persist_response(write: Callable[[], Awaitable[object]]) -> None:
    """Repeat only an idempotent local write, in a fresh transaction, after a database error."""
    try:
        await write()
    except (DBAPIError, OSError, PoolTimeout):
        # A lost commit acknowledgement may mean the first write succeeded.
        # Both callers reuse the response time, and extend never shortens an existing pause.
        await write()


def until(moment: datetime, seconds: float) -> datetime:
    try:
        return moment.astimezone(UTC) + timedelta(seconds=seconds)
    except OverflowError:
        # Keep a valid, very large instruction past any window; leave room
        # for rendering the timestamp in a timezone east of UTC.
        return datetime(9999, 12, 30, tzinfo=UTC)


@asynccontextmanager
async def _reserved_connection(engine: AsyncEngine) -> AsyncIterator[AsyncConnection]:
    # Clone the configured connection factory (including driver settings).
    # A private pool provides normal invalidation, reconnection and cleanup
    # even when the ordinary accounting pool has no free slots.
    dedicated = AsyncEngine(Engine(engine.pool.recreate(), engine.dialect, engine.url))
    try:
        async with dedicated.connect() as connection:
            yield connection
    finally:
        await dedicated.dispose()


# Compare backend start as well as PID because PostgreSQL may reuse a PID.
# Both sessions are registered before HTTP. A single lost session holds admission
# while its surviving peer can still publish a received reply. A dead process
# with neither session cannot subsequently produce any response.
_REGISTERED_BACKENDS = """
     FROM easyweek_voucher_followup_pauses p
     LEFT JOIN pg_stat_activity a ON a.pid = p.publisher_pid AND a.backend_start = p.publisher_started
     LEFT JOIN pg_stat_activity b ON b.pid = p.witness_pid AND b.backend_start = p.witness_started
"""


async def _lost_publisher(session: AsyncSession) -> bool:
    return bool(
        await session.scalar(
            text(
                "SELECT EXISTS(SELECT 1 "
                + _REGISTERED_BACKENDS
                + " WHERE p.publisher_pid IS NOT NULL AND (a.pid IS NULL) <> (b.pid IS NULL))"
            )
        )
    )


@asynccontextmanager
async def reserve_publication(
    session_maker: async_sessionmaker[AsyncSession],
    schedule_id: int,
    moment: datetime,
) -> AsyncIterator[PublishPause]:
    """Reserve two independently identifiable backends before the first HTTP call."""
    async with session_maker() as session:
        bind = session.bind
        engine = bind.engine if isinstance(bind, AsyncConnection) else bind
        if engine is None:
            raise RuntimeError("scheduled response publication requires a database bind")
    token = uuid4()
    backend = text("SELECT pid, backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()")
    async with _reserved_connection(engine) as gate, _reserved_connection(engine) as writer:
        async with writer.begin():
            writer_pid, writer_start = (await writer.execute(backend)).one()
        async with gate.begin():
            pid, start = (await gate.execute(backend)).one()
            # Keep live reservations and unexpired deadlines. Clean up abandoned
            # registrations left by a process exit, without touching its schedule.
            await gate.execute(
                text(
                    "DELETE FROM easyweek_voucher_followup_pauses WHERE id IN (SELECT p.id "
                    + _REGISTERED_BACKENDS
                    + " WHERE a.pid IS NULL AND b.pid IS NULL "
                    "AND (p.cooldown_until IS NULL OR p.cooldown_until <= :moment))"
                ),
                {"moment": moment},
            )
            await gate.execute(
                insert(Pause).values(
                    id=token,
                    source_schedule_id=schedule_id,
                    publisher_pid=pid,
                    publisher_started=start,
                    witness_pid=writer_pid,
                    witness_started=writer_start,
                )
            )

        async def ordered_write(deadline: datetime) -> None:
            async def publish_deadline() -> None:
                # This commit is independent of the potentially locked schedule.
                # If its acknowledgement is lost, the only possible retry is a
                # monotonic update of this same pre-registered publication.
                async with gate.begin():
                    await gate.execute(select(func.pg_advisory_xact_lock(func.hashtext(PUBLICATION_LOCK))))
                    await gate.execute(
                        update(Pause)
                        .where(Pause.id == token)
                        .values(cooldown_until=func.greatest(Pause.cooldown_until, deadline))
                    )

            await persist_response(publish_deadline)

            async def project() -> None:
                async with writer.begin():
                    await extend(writer, schedule_id, deadline)

            # The global deadline is now durable across the connection handoff
            # and interoperation with the existing schedule projection.
            try:
                await gate.execute(select(func.pg_advisory_xact_lock(func.hashtext(PUBLICATION_LOCK))))
                await persist_response(project)
            finally:
                try:
                    await gate.rollback()
                except DBAPIError as exc:
                    if not exc.connection_invalidated:
                        raise

        async def publish(deadline: datetime) -> None:
            # Finish publishing a received response even when the proof expires.
            task = asyncio.create_task(ordered_write(deadline))
            interrupted = None
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError as exc:
                    interrupted = exc
            task.result()
            if interrupted is not None:
                raise interrupted

        try:
            yield publish
        finally:

            async def retire() -> None:
                async with writer.begin():
                    await writer.execute(delete(Pause).where(Pause.id == token, Pause.cooldown_until.is_(None)))
                    await writer.execute(
                        update(Pause)
                        .where(Pause.id == token)
                        .values(publisher_pid=None, publisher_started=None, witness_pid=None, witness_started=None)
                    )

            await persist_response(retire)


async def lock_admission(session: AsyncSession) -> None:
    for key in (PUBLICATION_LOCK, ADMISSION_LOCK):
        await session.execute(select(func.pg_advisory_xact_lock(func.hashtext(key))))


async def try_lock_admission(session: AsyncSession) -> bool:
    for key in (PUBLICATION_LOCK, ADMISSION_LOCK):
        if not await session.scalar(select(func.pg_try_advisory_xact_lock(func.hashtext(key)))):
            return False
    return not await _lost_publisher(session)


async def active_until(session: AsyncSession, moment: datetime) -> datetime | None:
    deadline = await session.scalar(
        select(
            func.greatest(
                select(func.max(Schedule.cooldown_until)).where(Schedule.cooldown_until > moment).scalar_subquery(),
                select(func.max(Pause.cooldown_until)).where(Pause.cooldown_until > moment).scalar_subquery(),
            )
        )
    )
    if deadline is None and await _lost_publisher(session):
        # A read or a claim which was already in progress checks the same
        # reservation as a fresh lease. Missing evidence cannot admit a POST.
        return moment + RECHECK_INTERVAL
    return deadline


async def extend(session: AsyncSession | AsyncConnection, schedule_id: int, deadline: datetime) -> None:
    await session.execute(select(func.pg_advisory_xact_lock(func.hashtext(ADMISSION_LOCK))))
    known = await session.scalar(
        select(Pause.id).where(Pause.source_schedule_id == schedule_id, Pause.cooldown_until >= deadline).limit(1)
    )
    if known is None:
        # Older reader paths may report a pause only in their final outcome.
        # The same independent deadline then protects the other schedules.
        await session.execute(insert(Pause).values(id=uuid4(), source_schedule_id=schedule_id, cooldown_until=deadline))
    # The old column is a compatibility projection. An operator may currently
    # hold this specific schedule; the shared instruction is already durable.
    available = (
        select(Schedule.id).where(Schedule.id == schedule_id).with_for_update(skip_locked=True).scalar_subquery()
    )
    await session.execute(
        update(Schedule)
        .where(Schedule.id == available, or_(Schedule.cooldown_until.is_(None), Schedule.cooldown_until < deadline))
        .values(cooldown_until=deadline)
    )
