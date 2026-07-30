"""
Alembic environment — async-aware migration runner.

Forensic notes
--------------
DATABASE_URL is read via python-dotenv + os.environ at bootstrap rather
than instantiating the full app.core.config.Settings, because Settings
requires ETRADE OAuth access tokens that don't exist until AFTER the
handshake — and the OAuth audit log depends on the trades table that
this migration creates. Chicken-and-egg sidestep: read just the one
field we need here. This pattern is already endorsed in
scripts/etrade_auth.py for bootstrap-context env reads.

The DATABASE_URL fallback default below is read from
Settings.model_fields["DATABASE_URL"].default so the value lives in
exactly one place (app/core/config.py); alembic borrows it.

Target metadata
---------------
Base.metadata from app.models.trades. Adding a new model means
importing it here too, or alembic's autogenerate will not see it.
"""
from __future__ import annotations

import asyncio
import os
import sys
from logging.config import fileConfig

from alembic import context
from dotenv import load_dotenv
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import async_engine_from_config

from app.core.config import Settings
from app.models.trades import Base


load_dotenv()

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

_default_db_url = Settings.model_fields["DATABASE_URL"].default
_db_url = os.environ.get("DATABASE_URL", _default_db_url)
config.set_main_option("sqlalchemy.url", _db_url)

target_metadata = Base.metadata


def run_migrations_offline() -> None:
    """Emit SQL without opening a DB connection — used for review
    diffs and for environments where alembic shouldn't touch the DB."""
    context.configure(
        url=_db_url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
    )
    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection: Connection) -> None:
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        compare_type=True,
    )
    with context.begin_transaction():
        context.run_migrations()


async def run_async_migrations() -> None:
    """Open an async engine, hand the sync connection bridge to alembic
    via run_sync, then dispose the engine."""
    connectable = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)
    await connectable.dispose()


def run_migrations_online() -> None:
    # psycopg 3 async requires SelectorEventLoop on Windows; ProactorEventLoop
    # (the platform default) raises InterfaceError. loop_factory= (Python 3.12+)
    # is the modern replacement for the deprecated set_event_loop_policy.
    loop_factory = (
        asyncio.SelectorEventLoop if sys.platform == "win32" else None
    )
    asyncio.run(run_async_migrations(), loop_factory=loop_factory)


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
