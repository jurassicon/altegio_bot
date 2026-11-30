from collections.abc import Iterator
from contextlib import contextmanager

from asyncpg import PostgresError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from .settings import settings

engine: AsyncEngine = create_async_engine(
    settings.database_url,
    pool_pre_ping=True,
)

SessionLocal = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)


class LocalDatabaseUnavailable(Exception):
    """A local session failed to connect, execute its read or close."""

    def __init__(self, cause: BaseException) -> None:
        super().__init__("local database unavailable")
        self.cause = cause


@contextmanager
def local_database_read() -> Iterator[None]:
    """Keep driver, SQLAlchemy and socket failures at their local origin."""
    try:
        yield
    except (SQLAlchemyError, PostgresError, OSError) as exc:
        raise LocalDatabaseUnavailable(exc) from exc
