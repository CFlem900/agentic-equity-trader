"""
Lifespan smoke test — boots the FastAPI app, hits /health, shuts down.

The lifespan in app/main.py is the most brittle part of the codebase:
nine services instantiated in strict dependency order, three background
tasks launched, three cleanup callbacks registered. A misordered
dependency or a missing kwarg crashes the whole boot. This test runs
the entire lifespan end-to-end against a stubbed broker so a refactor
that breaks the wiring fails CI immediately.

What's mocked
-------------
* EtradeClient — replaced with a stub whose async methods raise
  EtradeClientError. The cascade and drawdown_monitor_loop both
  already handle that error path with a WARNING and continue, so the
  lifespan boots and the background loops survive their first failed
  iteration.

What's real
-----------
* Settings (loaded from monkeypatched env)
* SQLAlchemy async engine + sessionmaker (against the dedicated
  `etrader_autotrader_test` Postgres DB; schema pre-created by the
  conftest's _provisioned_test_database session fixture)
* OutcomeTracker, DrawdownManager, PDTComplianceChecker
* StrategyAggregator + BaselineMomentumStrategy
* AutoTrader (with a stubbed broker)
* The FastAPI app and its /health endpoint

What's NOT verified
-------------------
* Actual trade execution (no real broker)
* Real OAuth signing (the stub bypasses authlib entirely)
* Schema migrations (we don't run alembic — the conftest uses
  Base.metadata.create_all directly. Alembic-verification is a
  separate concern.)
"""
from __future__ import annotations

import pytest
from fastapi.testclient import TestClient


@pytest.fixture
def smoke_app(monkeypatch, _provisioned_test_database, test_database_url):
    """Boot the FastAPI app with dummy credentials, a stubbed broker,
    and the dedicated test Postgres DB. Yields the FastAPI instance.

    The _provisioned_test_database session-scoped fixture (from
    conftest) ensures the test DB exists with the full schema before
    the lifespan boots. No per-test TRUNCATE — this is a wiring test
    that tolerates whatever rows the prior tests left behind."""

    # 1. Set the env Settings requires in E*TRADE mode —
    #    ACCESS_TOKEN/SECRET/ACCOUNT_ID_KEY must be set rather than
    #    wiped, or Settings' credential validator fails the boot.
    monkeypatch.setenv("ETRADE_CONSUMER_KEY", "smoke_test_key")
    monkeypatch.setenv("ETRADE_CONSUMER_SECRET", "smoke_test_secret")
    monkeypatch.setenv("ETRADE_ACCESS_TOKEN", "smoke_test_access_token")
    monkeypatch.setenv("ETRADE_ACCESS_SECRET", "smoke_test_access_secret")
    monkeypatch.setenv(
        "ETRADE_ACCOUNT_ID_KEY", "smoke_test_account_id_key",
    )
    # Force IS_SANDBOX_MODE=false in the test environment so the
    # lifespan's `if IS_SANDBOX_MODE and SANDBOX_STUB_BALANCE_USD` gate
    # is short-circuited — otherwise the local .env's stub value would
    # leak in and add a synthetic_fill_loop task that this test isn't
    # asserting about. Sandbox-vs-prod is moot here because the broker
    # is fully stubbed; the test only cares about lifespan wiring.
    monkeypatch.setenv("IS_SANDBOX_MODE", "false")
    # The lifespan's create_async_engine will open against the test
    # Postgres DB. Schema is already present (conftest provisioned it).
    monkeypatch.setenv("DATABASE_URL", test_database_url)

    # 3. get_settings() is @lru_cache'd — clear so this test reads the
    #    monkeypatched env, not a stale Settings from a prior test.
    from app.core.config import get_settings
    get_settings.cache_clear()

    # 4. Stub the broker. No real OAuth signing, no real network. All
    #    methods raise EtradeClientError — the cascade and
    #    drawdown_monitor_loop already handle that error path.
    from app.services.etrade_client import EtradeClientError

    class _StubBroker:
        def __init__(self, **kwargs) -> None:
            pass

        async def __aenter__(self) -> "_StubBroker":
            return self

        async def __aexit__(self, *_exc) -> None:
            pass

        async def get_balance(self):
            raise EtradeClientError("smoke_test_stub")

        async def get_positions(self):
            raise EtradeClientError("smoke_test_stub")

        async def get_quote(self, symbol):
            raise EtradeClientError("smoke_test_stub")

        async def place_order(self, request):
            raise EtradeClientError("smoke_test_stub")

    monkeypatch.setattr("app.main.EtradeClient", _StubBroker)

    # 5. Speed up shutdown. The AutoTrader cycle's recovery_sleep is 5s;
    #    a 30s shutdown timeout is overkill here. 2s gives the cycle
    #    time to wake from one recovery sleep and exit cleanly; longer
    #    cycles get cancelled.
    monkeypatch.setattr(
        "app.main._NAMED_TASKS_SHUTDOWN_TIMEOUT_SECONDS", 2.0,
    )

    # 6. Import after monkeypatching so module-level references resolve
    #    to the stub.
    from app.main import app
    yield app

    get_settings.cache_clear()


def test_lifespan_boots_health_responds_and_tasks_launched(
    smoke_app,
) -> None:
    """End-to-end smoke: lifespan completes startup, /health returns
    200, all three background tasks are on app.state.tasks, lifespan
    shuts down within the (monkeypatched) timeout."""
    with TestClient(smoke_app) as client:
        response = client.get("/health")

        assert response.status_code == 200
        body = response.json()
        assert body["status"] == "ok"
        assert "killswitch_tripped" in body
        # No real broker → drawdown never updates → never trips.
        assert body["killswitch_tripped"] is False

        # Verify all six background tasks were launched. Catches
        # accidental task removal in future refactors. Update this set
        # whenever a new lifespan-managed task lands.
        task_names = {t.get_name() for t in smoke_app.state.tasks}
        assert task_names == {
            "autotrader_entry_loop",
            "autotrader_exit_loop",
            "outcome_tracker_poll_loop",
            "drawdown_monitor_loop",
            "asyncio_loop_watchdog",
            "bankroll_sweep_loop",
        }
