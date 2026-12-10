from __future__ import annotations

import asyncio
from logging.config import fileConfig

from sqlalchemy import pool
from sqlalchemy.ext.asyncio import async_engine_from_config

from alembic import context
from altegio_bot.models import Base, whatsapp_status_keys_v1
from altegio_bot.settings import settings

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def run_revision_chain() -> None:
    with context.begin_transaction():
        context.run_migrations()
        # The e5/f6 revisions share an inbox index with live webhook ingress.
        # Finish its transactional DDL only after all requested voucher DDL
        # and downgrade guards, with the final revision's index definition.
        # A refused downgrade rolls back before taking inbox locks. Concurrent
        # index builds in the forward migration keep their own commit boundary.
        opts = context.get_context().opts
        # A column of the inbox table is the same hazard as its index: the
        # ALTER holds its lock until the whole chain commits, so a revision
        # that runs it in place stops webhook ingress for as long as some
        # later voucher DDL waits on its own reader. Such revisions register
        # the statement here instead, and it runs once everything else is done.
        for statement in opts.get("pending_whatsapp_table_ddl", ()):
            context.execute(statement)
        pending = opts.get("pending_whatsapp_index_ddl", ())
        # An interrupted concurrent build may have left its index behind
        # without stamping its revision. Drop it before its expression function.
        if opts.get("drop_signed_status_index") or whatsapp_status_keys_v1.DROP_FUNCTION in pending:
            context.execute(whatsapp_status_keys_v1.DROP_SIGNED_INDEX)
        for statement in pending:
            context.execute(statement)


def include_object(object_, name, type_, reflected, compare_to):
    if type_ == "index" and name in (
        "ix_whatsapp_events_msg_id",
        "ix_whatsapp_events_cmd_body",
    ):
        return False
    return True


def run_migrations_offline() -> None:
    """Миграции без подключения к БД."""
    url = settings.database_url
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
        include_object=include_object,
    )

    run_revision_chain()


def do_run_migrations(connection) -> None:
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        compare_type=True,
        include_object=include_object,
    )

    run_revision_chain()


async def run_migrations_online() -> None:
    """Async-подключение к БД и запуск миграций."""
    config.set_main_option("sqlalchemy.url", settings.database_url)

    connectable = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
        future=True,
    )

    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)

    await connectable.dispose()


def run_migrations() -> None:
    if context.is_offline_mode():
        run_migrations_offline()
    else:
        asyncio.run(run_migrations_online())


run_migrations()
