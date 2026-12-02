"""Provider backoff shared by every automatic Karlsruhe follow-up."""

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

from sqlalchemy import func, or_, select, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncSession

from altegio_bot.models.models import EasyWeekVoucherFollowupSchedule as Schedule

ADMISSION_LOCK = "ew_scheduled_karlsruhe_reads"
RECHECK_INTERVAL = timedelta(minutes=5)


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


async def lock_admission(session: AsyncSession) -> None:
    await session.execute(select(func.pg_advisory_xact_lock(func.hashtext(ADMISSION_LOCK))))


async def active_until(session: AsyncSession, moment: datetime) -> datetime | None:
    return await session.scalar(select(func.max(Schedule.cooldown_until)).where(Schedule.cooldown_until > moment))


async def extend(session: AsyncSession, schedule_id: int, deadline: datetime) -> None:
    # The same transaction lock is taken before checking/committing a claim.
    # No HTTP is performed while holding it. An old or stopped schedule can
    # still receive an instruction for the shared integration.
    await lock_admission(session)
    await session.execute(
        update(Schedule)
        .where(Schedule.id == schedule_id, or_(Schedule.cooldown_until.is_(None), Schedule.cooldown_until < deadline))
        .values(cooldown_until=deadline)
    )
