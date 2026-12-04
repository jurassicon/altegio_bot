"""Provider backoff shared by every automatic Karlsruhe follow-up."""

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from asyncpg import PostgresError
from sqlalchemy import and_, delete, func, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker

from altegio_bot.models.models import EasyWeekVoucherFollowupPause as Pause
from altegio_bot.models.models import EasyWeekVoucherFollowupSchedule as Schedule

logger = logging.getLogger(__name__)

ADMISSION_LOCK = "ew_scheduled_karlsruhe_reads"
PUBLICATION_LOCK = "ew_scheduled_karlsruhe_publication"
RECHECK_INTERVAL = timedelta(minutes=5)
RECOVERY_INTERVAL = timedelta(minutes=3)
OBSERVATION_GAP = timedelta(seconds=90)
HEARTBEAT_SECONDS = 30
PERSIST_RETRY_SECONDS = 5
_DATABASE_ERROR = (DBAPIError, OSError, PoolTimeout, PostgresError)


def _reconnectable(exc: BaseException) -> bool:
    if isinstance(exc, (OSError, PoolTimeout, InterfaceError, OperationalError)):
        return True
    driver = exc.orig if isinstance(exc, DBAPIError) else exc
    state = getattr(driver, "sqlstate", "") or ""
    return (
        (isinstance(exc, DBAPIError) and exc.connection_invalidated)
        or state.startswith("08")
        or state
        in {
            "57P01",
            "57P02",
            "57P03",
            "53300",
            "40001",
            "40P01",
        }
    )


async def persist_response(write: Callable[[], Awaitable[object]]) -> None:
    """Repeat only an idempotent local write, in a fresh transaction, after a database error."""
    try:
        await write()
    except _DATABASE_ERROR:
        # A lost commit acknowledgement may mean the first write succeeded.
        # Both callers reuse the response time, and extend never shortens an existing pause.
        await write()


async def _persist_received(write: Callable[[], Awaitable[object]]) -> None:
    while True:
        try:
            await persist_response(write)
            return
        except _DATABASE_ERROR as exc:
            if not _reconnectable(exc):
                raise
            await asyncio.sleep(PERSIST_RETRY_SECONDS)


async def _finish_before_cancel(write: Callable[[], Awaitable[None]]) -> None:
    task = asyncio.create_task(write())
    interrupted = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as exc:
            interrupted = exc
    task.result()
    if interrupted is not None:
        raise interrupted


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


# PID alone is reusable. A timeout is measured from observing both original
# backends missing, so time spent with PostgreSQL unavailable cannot itself
# consume the worker's opportunity to reconnect and publish a received reply.
_REGISTERED_BACKENDS = """
     FROM easyweek_voucher_followup_pauses p
     LEFT JOIN pg_stat_activity a ON a.pid = p.publisher_pid AND a.backend_start = p.publisher_started
     LEFT JOIN pg_stat_activity b ON b.pid = p.witness_pid AND b.backend_start = p.witness_started
"""
_ORPHAN_WHERE = " WHERE p.publisher_pid IS NOT NULL AND a.pid IS NULL AND b.pid IS NULL"

# One statement decides each orphaned registration, because observing its
# recovery interval and retiring it are the same decision. Two statements with
# independent SKIP LOCKED could skip the observation of a row another session
# held and still delete it a moment later on the interval that observation was
# there to restart, which released a received instruction nobody had published.
# The CTE takes the row lock once, so a row it cannot lock is left untouched by
# both halves, and the UPDATE and the DELETE act on disjoint sets.
_OBSERVE_ORPHANS = (
    "WITH orphan AS MATERIALIZED ("
    "  SELECT p.id, CASE "
    "    WHEN p.recover_after IS NULL OR p.recovery_seen_at IS NULL OR p.recovery_seen_at < :oldest "
    "      OR p.recovery_server_started IS DISTINCT FROM pg_postmaster_start_time() "
    "    THEN :deadline ELSE p.recover_after END AS due "
    + _REGISTERED_BACKENDS
    + _ORPHAN_WHERE
    + " FOR UPDATE OF p SKIP LOCKED"
    "), observed AS ("
    "  UPDATE easyweek_voucher_followup_pauses t SET recover_after = o.due, recovery_seen_at = :moment, "
    "    recovery_server_started = pg_postmaster_start_time() "
    "  FROM orphan o WHERE t.id = o.id AND o.due > :moment"
    ") DELETE FROM easyweek_voucher_followup_pauses "
    "WHERE id IN (SELECT id FROM orphan WHERE due <= :moment)"
)


async def _lost_publisher(session: AsyncSession, moment: datetime) -> bool:
    # PostgreSQL caches backend activity within a transaction. Only this
    # observation starts recovery; registration never sweeps a live token.
    await session.execute(text("SELECT pg_stat_clear_snapshot()"))
    missing = text(
        "SELECT EXISTS(SELECT 1 "
        + _REGISTERED_BACKENDS
        + " WHERE p.publisher_pid IS NOT NULL AND (a.pid IS NULL OR b.pid IS NULL))"
    )
    if not await session.scalar(missing):
        return False
    # Recovery requires a continuous opportunity for the live publisher to
    # reconnect to this PostgreSQL instance. An outage, a restart or a skipped
    # observation between two of them must not consume that interval.
    await session.execute(
        text(_OBSERVE_ORPHANS),
        {"oldest": moment - OBSERVATION_GAP, "moment": moment, "deadline": moment + RECOVERY_INTERVAL},
    )
    return bool(await session.scalar(missing))


class PublicationExpired(RuntimeError):
    """An executor resumed after recovery closed its outstanding generation."""


class ResponsePublication:
    """Give each provider request a durable identity until its response is accounted for."""

    def __init__(self, engine: AsyncEngine, gate: AsyncConnection, writer: AsyncConnection, schedule_id: int):
        self.engine = engine
        self.gate = gate
        self.writer = writer
        self.schedule_id = schedule_id
        self.token: UUID | None = None
        self.fenced = False
        self.accounting_pending = False

    async def begin_request(self) -> None:
        if self.fenced:
            raise PublicationExpired
        if self.token is not None:
            # The first registration was reserved before the proof. A process
            # resumed from a long outage must not hand a retired token to HTTP.
            async with self.gate.begin():
                exists = await self.gate.scalar(select(Pause.id).where(Pause.id == self.token))
            if exists is None:
                self.fenced = True
                raise PublicationExpired
            return
        token = uuid4()
        backend = text("SELECT pid, backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()")

        async def register() -> None:
            async with self.writer.begin():
                writer_pid, writer_start = (await self.writer.execute(backend)).one()
            async with self.gate.begin():
                pid, start = (await self.gate.execute(backend)).one()
                # Only a completed response can be swept here. In particular,
                # a cached activity snapshot never invalidates another registration.
                await self.gate.execute(
                    insert(Pause)
                    .values(
                        id=token,
                        source_schedule_id=self.schedule_id,
                        publisher_pid=pid,
                        publisher_started=start,
                        witness_pid=writer_pid,
                        witness_started=writer_start,
                    )
                    .on_conflict_do_nothing(index_elements=[Pause.id])
                )

        await persist_response(register)
        self.token = token

    async def owns_request(self, session: AsyncSession) -> bool:
        owned = (
            self.token is not None
            and await session.scalar(select(Pause.id).where(Pause.id == self.token, Pause.publisher_pid.is_not(None)))
            is not None
        )
        if not owned:
            self.fenced = True
        return owned

    async def account_response(self, write: Callable[[], Awaitable[object]]) -> None:
        self.accounting_pending = True

        async def complete() -> None:
            await _persist_received(write)
            self.accounting_pending = False
            await self.finish_request()

        await _finish_before_cancel(complete)

    async def heartbeat(self) -> None:
        while True:
            await asyncio.sleep(HEARTBEAT_SECONDS)
            token = self.token
            if token is None:
                continue
            try:
                async with asyncio.timeout(HEARTBEAT_SECONDS), _reserved_connection(self.engine) as conn, conn.begin():
                    # A live owner renews the recovery opportunity even if
                    # neither of the original network connections survived.
                    await conn.execute(
                        update(Pause)
                        .where(Pause.id == token, Pause.publisher_pid.is_not(None), Pause.recover_after.is_not(None))
                        .values(recover_after=None)
                    )
            except _DATABASE_ERROR as exc:
                if not _reconnectable(exc):
                    raise

    async def finish_request(self) -> None:
        token = self.token
        if token is None:
            return

        async def close() -> None:
            async with self.writer.begin():
                closed = await self.writer.scalar(
                    update(Pause)
                    .where(Pause.id == token)
                    .values(
                        publisher_pid=None,
                        publisher_started=None,
                        witness_pid=None,
                        witness_started=None,
                        recover_after=func.now() + RECOVERY_INTERVAL,
                    )
                    .returning(Pause.id)
                )
                if closed is None:
                    self.fenced = True

        await persist_response(close)
        self.token = None

        # A lost DELETE acknowledgement is harmless: admission already sees a
        # completed generation. So is a DELETE that cannot be written at all —
        # the row this leaves behind holds nobody back and the next reservation
        # sweeps it, while failing the caller here would cost a recipient the
        # one attempt their window still had room for.
        async def discard() -> None:
            async with self.writer.begin():
                await self.writer.execute(delete(Pause).where(Pause.id == token, Pause.cooldown_until.is_(None)))

        try:
            await persist_response(discard)
        except _DATABASE_ERROR:
            logger.warning("could not remove the closed scheduled publication %s", token)

    async def publish(self, deadline: datetime) -> None:
        token = self.token
        if token is None:
            raise RuntimeError("received a pause without a scheduled request")

        self.accounting_pending = True

        async def publish_deadline() -> None:
            async with self.writer.begin():
                saved = await self.writer.scalar(
                    update(Pause)
                    .where(Pause.id == token)
                    .values(
                        cooldown_until=func.greatest(Pause.cooldown_until, deadline),
                        publisher_pid=None,
                        witness_pid=None,
                        publisher_started=None,
                        witness_started=None,
                        recover_after=None,
                    )
                    .returning(Pause.id)
                )
                if saved is None:
                    # The old token was reclaimed. Preserve the provider's
                    # actual deadline, but never let this owner start more HTTP.
                    self.fenced = True
                    await self.writer.execute(
                        insert(Pause).values(id=token, source_schedule_id=self.schedule_id, cooldown_until=deadline)
                    )

        async def project() -> None:
            async with self.writer.begin():
                await extend(self.writer, self.schedule_id, deadline)

        async def ordered_write() -> None:
            # The outer transaction guards admission across both write attempts.
            # If it dies, its durable generation is still outstanding. After a
            # prolonged outage the process keeps the received instruction: only
            # the local idempotent write may repeat.
            while self.token is not None:
                try:
                    await self.gate.execute(select(func.pg_advisory_xact_lock(func.hashtext(PUBLICATION_LOCK))))
                    await _persist_received(publish_deadline)
                    self.token = None
                    self.accounting_pending = False
                    await persist_response(project)
                except _DATABASE_ERROR as exc:
                    if not _reconnectable(exc):
                        raise
                    if self.token is None:
                        # Projection is optional; subsequent accounting can
                        # still copy the already committed global deadline.
                        return
                    await self.gate.invalidate()
                finally:
                    try:
                        await self.gate.rollback()
                    except DBAPIError as exc:
                        if not exc.connection_invalidated:
                            raise
                if self.token is not None:
                    await asyncio.sleep(PERSIST_RETRY_SECONDS)

        await _finish_before_cancel(ordered_write)


@asynccontextmanager
async def reserve_publication(
    session_maker: async_sessionmaker[AsyncSession],
    schedule_id: int,
    moment: datetime,
) -> AsyncIterator[ResponsePublication]:
    async with session_maker() as session:
        bind = session.bind
        engine = bind.engine if isinstance(bind, AsyncConnection) else bind
        if engine is None:
            raise RuntimeError("scheduled response publication requires a database bind")
    async with _reserved_connection(engine) as gate, _reserved_connection(engine) as writer:
        async with gate.begin():
            await gate.execute(
                delete(Pause).where(
                    Pause.publisher_pid.is_(None),
                    Pause.witness_pid.is_(None),
                    or_(
                        Pause.cooldown_until <= moment,
                        and_(Pause.cooldown_until.is_(None), Pause.recover_after <= func.now()),
                    ),
                )
            )
        publication = ResponsePublication(engine, gate, writer, schedule_id)
        await publication.begin_request()
        heartbeat = asyncio.create_task(publication.heartbeat())
        try:
            yield publication
        finally:
            heartbeat.cancel()
            with suppress(asyncio.CancelledError):
                await heartbeat
            if not publication.accounting_pending:
                await publication.finish_request()


async def lock_admission(session: AsyncSession) -> None:
    for key in (PUBLICATION_LOCK, ADMISSION_LOCK):
        await session.execute(select(func.pg_advisory_xact_lock(func.hashtext(key))))


async def try_lock_admission(session: AsyncSession, moment: datetime) -> bool:
    for key in (PUBLICATION_LOCK, ADMISSION_LOCK):
        if not await session.scalar(select(func.pg_try_advisory_xact_lock(func.hashtext(key)))):
            return False
    return not await _lost_publisher(session, moment)


async def recover_idle_publications(session: AsyncSession, moment: datetime) -> None:
    # A worker may see an empty queue because a peer already locked its only
    # due position. Take the admission locks only if there is recovery work;
    # try_lock_admission checks the registration again under those locks.
    orphan = text("SELECT EXISTS(SELECT 1 " + _REGISTERED_BACKENDS + _ORPHAN_WHERE + ")")
    if await session.scalar(orphan):
        await try_lock_admission(session, moment)


@dataclass(frozen=True)
class ProviderPause:
    """An outstanding publication has no deadline until its writer records one."""

    until: datetime | None

    def blocks_at(self, moment: datetime) -> bool:
        return self.until is None or self.until > moment


async def active_until(session: AsyncSession, moment: datetime) -> ProviderPause | None:
    # The writer retires its registration and publishes the deadline in one
    # commit. If its lock connection dies, that commit can race admission.
    # Once recovery sees the registration closed, read the deadline it left.
    if await _lost_publisher(session, moment):
        return ProviderPause(None)
    deadline = await session.scalar(
        select(
            func.greatest(
                select(func.max(Schedule.cooldown_until)).where(Schedule.cooldown_until > moment).scalar_subquery(),
                select(func.max(Pause.cooldown_until)).where(Pause.cooldown_until > moment).scalar_subquery(),
            )
        )
    )
    return ProviderPause(deadline) if deadline is not None else None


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
