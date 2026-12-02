"""Provider backoff shared by every automatic Karlsruhe follow-up."""

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

from sqlalchemy import func, or_, select, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

from altegio_bot.models.models import EasyWeekVoucherFollowupSchedule as Schedule

ADMISSION_LOCK = "ew_scheduled_karlsruhe_reads"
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
async def reserve_publication(
    session_maker: async_sessionmaker[AsyncSession], schedule_id: int
) -> AsyncIterator[PublishPause]:
    """Reserve an idle connection before HTTP so a full accounting pool cannot hide a received pause."""
    async with session_maker() as session:
        bind = session.bind
        engine = bind.engine if isinstance(bind, AsyncConnection) else bind
        if engine is None:
            raise RuntimeError("scheduled response publication requires a database bind")
    async with engine.connect() as connection:
        # Detaching returns the pool slot immediately, even for a pool of one.
        # No transaction starts until an actual backoff needs publishing. The
        # context closes this physical connection on completion or cancellation.
        await connection.run_sync(lambda bound: bound.detach())

        async def publish(deadline: datetime) -> None:
            ordered = False

            async def write() -> None:
                nonlocal ordered
                if connection.invalidated:
                    # A replacement backend must also be dedicated before
                    # taking a session lock; the lost session no longer owns it.
                    await connection.run_sync(lambda bound: bound.detach())
                    ordered = False
                async with connection.begin():
                    if not ordered:
                        # Keep the publication ordered with admissions through
                        # a rollback and the ensuing retry in a fresh transaction.
                        await connection.execute(select(func.pg_advisory_lock(func.hashtext(ADMISSION_LOCK))))
                        ordered = True
                    await extend(connection, schedule_id, deadline)

            try:
                await persist_response(write)
            finally:
                if not connection.invalidated:
                    # This private backend has no other session locks. Also
                    # release an acquisition whose acknowledgement was lost.
                    try:
                        async with connection.begin():
                            await connection.execute(select(func.pg_advisory_unlock_all()))
                    except BaseException:
                        # Closing the detached backend releases all session
                        # locks, including when cancellation interrupts cleanup.
                        await connection.close()
                        raise

        yield publish


async def lock_admission(session: AsyncSession | AsyncConnection) -> None:
    await session.execute(select(func.pg_advisory_xact_lock(func.hashtext(ADMISSION_LOCK))))


async def active_until(session: AsyncSession, moment: datetime) -> datetime | None:
    return await session.scalar(select(func.max(Schedule.cooldown_until)).where(Schedule.cooldown_until > moment))


async def extend(session: AsyncSession | AsyncConnection, schedule_id: int, deadline: datetime) -> None:
    # The same transaction lock is taken before checking/committing a claim.
    # No HTTP is performed while holding it. An old or stopped schedule can
    # still receive an instruction for the shared integration.
    await lock_admission(session)
    await session.execute(
        update(Schedule)
        .where(Schedule.id == schedule_id, or_(Schedule.cooldown_until.is_(None), Schedule.cooldown_until < deadline))
        .values(cooldown_until=deadline)
    )
