"""Provider backoff shared by every automatic Karlsruhe follow-up."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

from sqlalchemy import func, or_, select, update
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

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


@asynccontextmanager
async def reserve_publication(
    session_maker: async_sessionmaker[AsyncSession], schedule_id: int
) -> AsyncIterator[PublishPause]:
    """Keep received provider backoff ordered across a failed UPDATE or commit."""
    async with session_maker() as session:
        bind = session.bind
        engine = bind.engine if isinstance(bind, AsyncConnection) else bind
        if engine is None:
            raise RuntimeError("scheduled response publication requires a database bind")
    async with _reserved_connection(engine) as gate, _reserved_connection(engine) as writer:

        async def ordered_write(deadline: datetime) -> None:
            async def acquire_gate() -> None:
                try:
                    await gate.execute(select(func.pg_advisory_xact_lock(func.hashtext(PUBLICATION_LOCK))))
                except (DBAPIError, OSError, PoolTimeout):
                    await gate.rollback()
                    raise

            async def write() -> None:
                async with writer.begin():
                    await extend(writer, schedule_id, deadline)

            # There is no transaction during HTTP. Only after receipt, the
            # first connection fences admissions while the other commits, or
            # reconnects and repeats an unacknowledged commit. Neither needs
            # a checkout from the main pool.
            try:
                await persist_response(acquire_gate)
                await persist_response(write)
            finally:
                try:
                    await gate.rollback()
                except DBAPIError as exc:
                    # Losing this read-only backend already released its lock.
                    # The other backend independently owns its commit result.
                    if not exc.connection_invalidated:
                        raise

        async def publish(deadline: datetime) -> None:
            # The proof may time out while PostgreSQL waits for a row. Finish
            # the already received instruction before propagating cancellation
            # and before either connection can be returned to its pool.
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

        yield publish


async def lock_admission(session: AsyncSession) -> None:
    for key in (PUBLICATION_LOCK, ADMISSION_LOCK):
        await session.execute(select(func.pg_advisory_xact_lock(func.hashtext(key))))


async def try_lock_admission(session: AsyncSession) -> bool:
    for key in (PUBLICATION_LOCK, ADMISSION_LOCK):
        if not await session.scalar(select(func.pg_try_advisory_xact_lock(func.hashtext(key)))):
            return False
    return True


async def active_until(session: AsyncSession, moment: datetime) -> datetime | None:
    return await session.scalar(select(func.max(Schedule.cooldown_until)).where(Schedule.cooldown_until > moment))


async def extend(session: AsyncSession | AsyncConnection, schedule_id: int, deadline: datetime) -> None:
    # Also used by outcome accounting. The row write shares the inner
    # admission lock; a reserved writer already has its independent outer gate.
    await session.execute(select(func.pg_advisory_xact_lock(func.hashtext(ADMISSION_LOCK))))
    await session.execute(
        update(Schedule)
        .where(Schedule.id == schedule_id, or_(Schedule.cooldown_until.is_(None), Schedule.cooldown_until < deadline))
        .values(cooldown_until=deadline)
    )
