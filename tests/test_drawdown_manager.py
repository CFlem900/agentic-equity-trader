"""DrawdownManager phantom-trip defense — exact failure pattern test."""
from __future__ import annotations

import logging
from decimal import Decimal

import pytest
import pytest_asyncio

from app.core.config import Settings
from app.models.trades import SecurityType, Side, Trade, TradeStatus
from app.services.drawdown_manager import DrawdownManager


@pytest.fixture
def settings(test_database_url) -> Settings:
    """DATABASE_URL is taken from the conftest's test_database_url so
    Settings validation passes; DrawdownManager itself doesn't open a
    DB connection from Settings — it uses the injected session_factory."""
    return Settings(
        ETRADE_CONSUMER_KEY="dummy",
        ETRADE_CONSUMER_SECRET="dummy",
        ETRADE_ACCESS_TOKEN="dummy",
        ETRADE_ACCESS_SECRET="dummy",
        ETRADE_ACCOUNT_ID_KEY="dummy",
        IS_SANDBOX_MODE=True,
        DATABASE_URL=test_database_url,
        MAX_DRAWDOWN_PCT=0.10,
    )


@pytest_asyncio.fixture
async def session_factory_with_5_open_positions(test_session_factory):
    """The test DB has been TRUNCATEd by the test_engine fixture; this
    fixture seeds 5 SUBMITTED trades (i.e., 5 positions we believe we
    hold) and yields the factory."""
    async with test_session_factory() as session:
        for i in range(5):
            session.add(
                Trade(
                    order_id=f"open-{i}",
                    symbol=f"SYM{i}",
                    security_type=SecurityType.EQUITY,
                    side=Side.LONG,
                    quantity_shares=Decimal("10"),
                    entry_price_usd=Decimal("100"),
                    status=TradeStatus.SUBMITTED,
                    strategy_tag="phantom_trip_test",
                )
            )
        await session.commit()
    yield test_session_factory


@pytest.mark.asyncio
async def test_zero_balance_with_open_positions_bypasses_killswitch(
    settings, session_factory_with_5_open_positions, caplog
):
    """Exact failure pattern from the spec:
    'broker returns balance=$0 with 5 open positions' →
    cross-validation guard engages bypass, killswitch does NOT trip."""
    caplog.set_level(logging.WARNING, logger="app.services.drawdown_manager")

    manager = DrawdownManager(
        settings=settings,
        session_factory=session_factory_with_5_open_positions,
        max_drawdown_pct=0.10,
        required_consecutive_breaches=2,
        init_grace_seconds=0.0,        # bypass grace so the test exercises
                                       # the cross-validation defense, not
                                       # the boot grace defense.
    )
    manager.start()

    # 1. Establish a healthy peak.
    await manager.update_peak_equity(50_000.0)
    assert manager.state().peak_equity_usd == Decimal("50000")

    # 2. Broker now reports $0 — phantom trip pattern.
    engaged = await manager.update_peak_equity(0.0)

    # The guard must engage: killswitch stays disengaged, breach streak
    # untouched, peak preserved, WARNING logged with the right reason.
    assert engaged is False
    assert manager.killswitch_engaged is False
    state = manager.state()
    assert state.consecutive_breach_count == 0
    assert state.peak_equity_usd == Decimal("50000")
    assert "cross_validation_suspect" in caplog.text
    assert "open_positions=5" in caplog.text
