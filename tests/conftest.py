"""
Pytest configuration — shared DB fixtures for the test suite.

Database strategy
-----------------
Tests run against the live Postgres in the Docker container
(`etrader_autotrader_postgres`, port 5434), specifically a DEDICATED
`etrader_autotrader_test` database that this conftest creates on
first run. Per-test isolation via TRUNCATE before each test.

Why not SQLite/aiosqlite?
  Dialect divergence. The schema uses Postgres-native types (JSONB,
  enum types) and outcome_tracker uses SQLAlchemy 2.0 `case()` which
  that test's docstring explicitly flags as dialect-sensitive. SQLite
  gives false confidence; the same engine as production catches
  dialect bugs at CI time rather than in the live cascade.

Skip behavior
-------------
If Postgres is unreachable on port 5434, every test that depends on
the DB fixtures is skipped with a clear message. Pure-unit tests
(baseline_momentum, strategy_aggregator) don't depend on these
fixtures and run unconditionally.

Override
--------
TEST_DATABASE_URL env var overrides the default — useful for pointing
CI at a different Postgres host or port.
"""
from __future__ import annotations

import asyncio
import os
import sys
from urllib.parse import urlparse

import pytest
import pytest_asyncio
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import (
    async_sessionmaker,
    create_async_engine,
)

from app.models.trades import Base
# Importing the BankrollSnapshot model registers it on Base.metadata
# so create_all sees it. Without this import the test DB would lack
# the bankroll_snapshots table.
from app.models.bankroll import BankrollSnapshot  # noqa: F401


# Default test DB URL — overridable via TEST_DATABASE_URL. Same
# host/port/credentials as the live Postgres container; the database
# name is `etrader_autotrader_test` to keep production audit data
# walled off from per-test TRUNCATEs.
_DEFAULT_TEST_DB_URL = (
    "postgresql+psycopg://etrader:etrader_local_dev"
    "@localhost:5434/etrader_autotrader_test"
)
# Admin DB URL — connecting to `postgres` (the default admin DB)
# lets us CREATE DATABASE for the test DB if it doesn't yet exist.
# CREATE DATABASE cannot run inside a transaction in Postgres, hence
# the AUTOCOMMIT isolation level on the admin engine below.
_ADMIN_DB_URL = (
    "postgresql+psycopg://etrader:etrader_local_dev"
    "@localhost:5434/postgres"
)


def _resolve_test_database_url() -> str:
    return os.environ.get("TEST_DATABASE_URL", _DEFAULT_TEST_DB_URL)


def _database_name(url: str) -> str:
    # `postgresql+psycopg://...` is not parseable by stdlib urlparse;
    # strip the +driver suffix first.
    return urlparse(url.replace("+psycopg", "")).path.lstrip("/")


@pytest.fixture(scope="session")
def event_loop_policy():
    """Override pytest-asyncio's default event loop policy.

    On Windows this MUST be SelectorEventLoopPolicy: psycopg 3 async is
    incompatible with the platform-default ProactorEventLoop and raises
    `psycopg.InterfaceError` on every async DB call otherwise. This is
    the same constraint production satisfies via `run.py`'s
    `asyncio.run(..., loop_factory=asyncio.SelectorEventLoop)` — see
    run.py's module docstring for the upstream uvicorn workaround.

    On non-Windows platforms the default policy is used unchanged.
    """
    if sys.platform == "win32":
        return asyncio.WindowsSelectorEventLoopPolicy()
    return asyncio.DefaultEventLoopPolicy()


@pytest.fixture(scope="session")
def test_database_url() -> str:
    """Async DB URL for the test database. Fixtures consume this so
    they don't need to know about the test-vs-prod split."""
    return _resolve_test_database_url()


@pytest_asyncio.fixture(scope="session")
async def _provisioned_test_database(test_database_url):
    """Ensure the test DB exists and the schema is applied. Runs once
    per pytest invocation. Skips DB-dependent tests if Postgres is
    unreachable rather than failing them with a connection error."""
    target = _database_name(test_database_url)
    try:
        admin_engine = create_async_engine(
            _ADMIN_DB_URL, isolation_level="AUTOCOMMIT",
        )
        async with admin_engine.connect() as conn:
            exists = await conn.scalar(
                sa.text(
                    "SELECT 1 FROM pg_database WHERE datname = :n"
                ),
                {"n": target},
            )
            if not exists:
                # CREATE DATABASE — DDL identifier must be inlined
                # (Postgres rejects bind parameters in DDL position).
                # `target` is sourced from our own env constant, not
                # user input — no injection vector.
                await conn.execute(sa.text(f'CREATE DATABASE "{target}"'))
        await admin_engine.dispose()
    except Exception as e:
        pytest.skip(
            f"Postgres unreachable on port 5434 — skipping DB tests. "
            f"Start the container with `docker compose up -d`. "
            f"Connection error: {e}"
        )

    # Apply schema via Base.metadata.create_all (NOT alembic — matches
    # the prior SQLite test pattern; alembic-verification is a
    # separate concern).
    test_engine = create_async_engine(test_database_url)
    async with test_engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await test_engine.dispose()
    yield


@pytest_asyncio.fixture
async def test_engine(_provisioned_test_database, test_database_url):
    """Per-test engine to the test DB. TRUNCATEs all tables before
    yielding so each test starts on a clean slate."""
    engine = create_async_engine(test_database_url)
    async with engine.begin() as conn:
        # CASCADE handles future FK relationships; RESTART IDENTITY
        # resets autoincrement sequences so id values are predictable
        # within a single test.
        for table in reversed(Base.metadata.sorted_tables):
            await conn.execute(
                sa.text(
                    f'TRUNCATE TABLE "{table.name}" '
                    f'RESTART IDENTITY CASCADE'
                )
            )
    yield engine
    await engine.dispose()


@pytest_asyncio.fixture
async def test_session_factory(test_engine):
    """Async sessionmaker bound to the (clean) test DB engine."""
    return async_sessionmaker(test_engine, expire_on_commit=False)
