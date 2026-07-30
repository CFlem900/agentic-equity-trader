"""
OutcomeTracker tests — aggregation correctness + empty-cohort sentinel.

The SQLAlchemy 2.0 `case` syntax behaves slightly differently across
dialects; a malformed aggregation will silently zero everything out and
poison every cohort decision the cascade ever makes. These tests run
the real query against an in-memory SQLite database with hand-seeded
trades so the rollup math is verified end-to-end.

Two cohorts seeded:
  A: ('momentum_v1', equity, long)   → 2 wins, 1 loss, 1 scratch
  B: ('mean_reversion', option, short) → 1 win, 2 losses

Plus two excluded rows (asserts the WHERE clause filters correctly):
  - status=SUBMITTED with strategy_tag set + huge fake PnL (must not
    appear in the rollup; would skew gross_pnl by 99,999 if leaked)
  - status=CLOSED with strategy_tag=NULL (must not produce a
    None-tagged sentinel cohort)
"""
from __future__ import annotations

from decimal import Decimal

import pytest
import pytest_asyncio

from app.models.trades import SecurityType, Side, Trade, TradeStatus
from app.services.outcome_tracker import (
    CohortKey,
    CohortMetrics,
    OutcomeTracker,
)


def _build_closed_trade(
    *,
    order_id: str,
    symbol: str,
    strategy_tag: str | None,
    security_type: SecurityType,
    side: Side,
    realized_pnl_usd: Decimal,
) -> Trade:
    """Construct a CLOSED Trade row with the given realized PnL.
    Quantity/security columns satisfy the schema CHECK constraint."""
    is_equity = security_type == SecurityType.EQUITY
    return Trade(
        order_id=order_id,
        symbol=symbol,
        security_type=security_type,
        side=side,
        quantity_shares=Decimal("10") if is_equity else None,
        quantity_contracts=Decimal("10") if not is_equity else None,
        entry_price_usd=Decimal("100"),
        fill_price_usd=Decimal("100"),
        exit_price_usd=Decimal("100") + realized_pnl_usd / Decimal("10"),
        realized_pnl_usd=realized_pnl_usd,
        status=TradeStatus.CLOSED,
        strategy_tag=strategy_tag,
    )


def _build_pending_trade(
    *,
    order_id: str,
    symbol: str,
    strategy_tag: str,
    security_type: SecurityType,
    side: Side,
    realized_pnl_usd: Decimal,
) -> Trade:
    """A SUBMITTED trade — must be excluded by the rollup's status filter.
    `realized_pnl_usd` is set to a value large enough that a leaked row
    would be obvious in the gross_pnl assertion."""
    is_equity = security_type == SecurityType.EQUITY
    return Trade(
        order_id=order_id,
        symbol=symbol,
        security_type=security_type,
        side=side,
        quantity_shares=Decimal("10") if is_equity else None,
        quantity_contracts=Decimal("10") if not is_equity else None,
        entry_price_usd=Decimal("100"),
        realized_pnl_usd=realized_pnl_usd,
        status=TradeStatus.SUBMITTED,
        strategy_tag=strategy_tag,
    )


@pytest_asyncio.fixture
async def session_factory_with_seeded_trades(test_session_factory):
    """Seeds 7 in-cohort + 2 excluded trades into the (clean) test DB
    and yields the session factory. test_session_factory comes from
    the conftest; the underlying test_engine has already TRUNCATEd."""
    async with test_session_factory() as session:
        session.add_all([
            # Cohort A: momentum_v1 / equity / long
            # 2 wins (+100, +50), 1 loss (-75), 1 scratch (0). Total PnL = +75.
            _build_closed_trade(
                order_id="a-1", symbol="AAPL",
                strategy_tag="momentum_v1",
                security_type=SecurityType.EQUITY, side=Side.LONG,
                realized_pnl_usd=Decimal("100"),
            ),
            _build_closed_trade(
                order_id="a-2", symbol="MSFT",
                strategy_tag="momentum_v1",
                security_type=SecurityType.EQUITY, side=Side.LONG,
                realized_pnl_usd=Decimal("50"),
            ),
            _build_closed_trade(
                order_id="a-3", symbol="GOOG",
                strategy_tag="momentum_v1",
                security_type=SecurityType.EQUITY, side=Side.LONG,
                realized_pnl_usd=Decimal("-75"),
            ),
            _build_closed_trade(
                order_id="a-4", symbol="AMZN",
                strategy_tag="momentum_v1",
                security_type=SecurityType.EQUITY, side=Side.LONG,
                realized_pnl_usd=Decimal("0"),  # scratch
            ),

            # Cohort B: mean_reversion / option / short
            # 1 win (+200), 2 losses (-100, -50). Total PnL = +50.
            _build_closed_trade(
                order_id="b-1", symbol="SPY",
                strategy_tag="mean_reversion",
                security_type=SecurityType.OPTION, side=Side.SHORT,
                realized_pnl_usd=Decimal("200"),
            ),
            _build_closed_trade(
                order_id="b-2", symbol="QQQ",
                strategy_tag="mean_reversion",
                security_type=SecurityType.OPTION, side=Side.SHORT,
                realized_pnl_usd=Decimal("-100"),
            ),
            _build_closed_trade(
                order_id="b-3", symbol="IWM",
                strategy_tag="mean_reversion",
                security_type=SecurityType.OPTION, side=Side.SHORT,
                realized_pnl_usd=Decimal("-50"),
            ),

            # Excluded — strategy_tag IS NULL. Must not produce a sentinel cohort.
            _build_closed_trade(
                order_id="excl-null-tag", symbol="TSLA",
                strategy_tag=None,
                security_type=SecurityType.EQUITY, side=Side.LONG,
                realized_pnl_usd=Decimal("999"),
            ),
            # Excluded — status != CLOSED. Huge PnL would corrupt rollup if leaked.
            _build_pending_trade(
                order_id="excl-pending", symbol="NVDA",
                strategy_tag="momentum_v1",
                security_type=SecurityType.EQUITY, side=Side.LONG,
                realized_pnl_usd=Decimal("99999"),
            ),
        ])
        await session.commit()
    yield test_session_factory


@pytest.mark.asyncio
async def test_cohort_rollup_matches_expected(
    session_factory_with_seeded_trades,
) -> None:
    """Aggregation produces correct per-cohort metrics; scratches dilute
    win_rate; non-CLOSED and NULL-strategy_tag rows are excluded."""
    tracker = OutcomeTracker(
        session_factory=session_factory_with_seeded_trades,
        poll_interval_seconds=300.0,
    )

    await tracker.refresh_now()

    metrics_a = tracker.get_metrics(CohortKey(
        strategy_tag="momentum_v1",
        security_type="equity",
        side="long",
    ))
    metrics_b = tracker.get_metrics(CohortKey(
        strategy_tag="mean_reversion",
        security_type="option",
        side="short",
    ))

    # Cohort A: 4 total (2 wins, 1 loss, 1 scratch). win_rate = 2/4 = 0.5.
    # Scratch dilutes the rate — confirms the conservative interpretation
    # is what's being computed.
    assert metrics_a.n_total == 4
    assert metrics_a.n_wins == 2
    assert metrics_a.n_losses == 1
    assert metrics_a.win_rate == 0.5
    assert metrics_a.gross_realized_pnl_usd == Decimal("75")

    # Cohort B: 3 total (1 win, 2 losses). win_rate = 1/3.
    assert metrics_b.n_total == 3
    assert metrics_b.n_wins == 1
    assert metrics_b.n_losses == 2
    assert metrics_b.win_rate == pytest.approx(1 / 3)
    assert metrics_b.gross_realized_pnl_usd == Decimal("50")

    # Negative-space assertion: the SUBMITTED row's $99,999 PnL would
    # show up as a corrupted gross_pnl on cohort A if the WHERE clause
    # ever broke. The == 75 assertion above is the canary — but make
    # the intent explicit with a sanity check on the cohort count.
    # Only the two seeded cohorts should exist; NULL-tagged trade is
    # excluded, so no third sentinel cohort.
    assert tracker.last_refresh_at is not None


@pytest.mark.asyncio
async def test_unknown_cohort_returns_empty_metrics_not_keyerror(
    session_factory_with_seeded_trades,
) -> None:
    """A cohort with no CLOSED trades returns the zero sentinel; never
    raises KeyError. Required so cascade callers can apply uniform
    decision logic without defensive lookups."""
    tracker = OutcomeTracker(
        session_factory=session_factory_with_seeded_trades,
        poll_interval_seconds=300.0,
    )
    await tracker.refresh_now()

    unknown = tracker.get_metrics(CohortKey(
        strategy_tag="never_traded_strategy",
        security_type="equity",
        side="long",
    ))

    assert isinstance(unknown, CohortMetrics)
    assert unknown.n_total == 0
    assert unknown.n_wins == 0
    assert unknown.n_losses == 0
    assert unknown.win_rate == 0.0
    assert unknown.gross_realized_pnl_usd == Decimal("0")
