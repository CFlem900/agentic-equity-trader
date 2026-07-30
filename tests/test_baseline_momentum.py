"""
BaselineMomentumStrategy tests — the spread-width entry filter.

If the spread filter ever inverts, the strategy will START trading
illiquid wide-spread tickers (max slippage exposure) instead of the
tight-spread liquid names it's supposed to target. These two tests pin
the contract on both sides of the 1% boundary.

Sizing-arg math (used by the tight-spread test below)
----------------------------------------------------
With ``last=100.00`` and ``spread_pct=0.005``, ``ask = 100.25``.
With ``buying_power_usd=1000``, ``risk_per_trade_pct=0.01``,
``max_notional_per_trade_usd=1005``, ``stop_loss_bps=50``:

    risk_dollars            = 1000 × 0.01      = 10.00
    stop_distance           = 100.25 × 50/10000 = 0.50125
    shares_from_risk        = 10.00 / 0.50125  ≈ 19.95
    shares_from_notional    = 1005 / 100.25    ≈ 10.02
    final = floor( min(19.95, 10.02) )         = 10
    cap_applied = "notional"
"""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

import pytest

from app.services.broker_protocol import Quote
from app.strategies.baseline_momentum import BaselineMomentumStrategy


def _quote_with_spread(spread_pct: float, symbol: str = "AAPL") -> Quote:
    """Build a Quote with a specific bid-ask spread, expressed as a
    fraction of `last_usd`. last is fixed at $100 so the math is easy
    to verify by inspection."""
    last = Decimal("100.00")
    half_spread = Decimal(str(spread_pct / 2)) * last
    bid = last - half_spread
    ask = last + half_spread
    now = datetime.now(tz=timezone.utc)
    return Quote(
        symbol=symbol,
        bid_usd=bid,
        ask_usd=ask,
        last_usd=last,
        volume=100_000,
        quote_status="REALTIME",
        quote_time_utc=now,
        received_at_utc=now,
        raw={},
    )


class _StubMarketData:
    """Minimal MarketDataInterface stub — returns the configured quote
    for every symbol the strategy asks about."""

    def __init__(self, quote: Quote) -> None:
        self._quote = quote

    async def get_quote(self, symbol: str) -> Quote:
        # The fixture quote may be for a different symbol than what's
        # requested; that's fine for a strategy-filter test — the
        # strategy uses bid/ask/last from the quote regardless of which
        # ticker generated it.
        return self._quote


@pytest.mark.asyncio
async def test_tight_spread_generates_long_candidate() -> None:
    """spread = 0.5% (well under 1% threshold) → 1 candidate emitted."""
    quote = _quote_with_spread(spread_pct=0.005)
    strategy = BaselineMomentumStrategy(
        market_data=_StubMarketData(quote),
        target_symbols=["AAPL"],
        risk_per_trade_pct=0.01,
        max_notional_per_trade_usd=Decimal("1005"),
        stop_loss_bps=50,
        max_spread_pct=0.01,
        max_quote_age_seconds=5.0,
    )

    candidates = await strategy.generate_candidates(
        buying_power_usd=Decimal("1000"),
    )

    assert len(candidates) == 1
    c = candidates[0]
    assert c.symbol == "AAPL"
    assert c.side == "long"
    assert c.action == "open"
    assert c.security_type == "equity"
    # Sizing math is pinned in the module docstring above. With these
    # inputs the notional cap is the binding constraint.
    assert c.quantity == Decimal("10")
    assert c.strategy_tag == "baseline_momentum_v1"
    assert c.limit_price_usd == quote.ask_usd
    # Forensic compliance — decision_inputs must carry the metrics that
    # drove the decision (Section 5.5).
    assert c.decision_inputs["spread_pct"] == pytest.approx(0.005)
    assert "quote_age_sec" in c.decision_inputs
    assert c.decision_inputs["bid_usd"] == str(quote.bid_usd)
    assert c.decision_inputs["ask_usd"] == str(quote.ask_usd)
    # Sizing trail — pins that the audit row will be able to answer
    # "why this share count?" without re-deriving from logs.
    assert c.decision_inputs["sizing_buying_power_usd"] == "1000"
    assert c.decision_inputs["sizing_stop_loss_bps"] == 50
    assert c.decision_inputs["sizing_cap_applied"] == "notional"
    assert c.decision_inputs["sizing_final_shares"] == "10"


@pytest.mark.asyncio
async def test_wide_spread_returns_no_candidate() -> None:
    """spread = 2% (well over the 1% threshold) → no candidates emitted.
    Inverting this filter would have the bot opening positions in the
    least-liquid tickers in the universe."""
    quote = _quote_with_spread(spread_pct=0.02)
    strategy = BaselineMomentumStrategy(
        market_data=_StubMarketData(quote),
        target_symbols=["AAPL"],
        risk_per_trade_pct=0.01,
        max_notional_per_trade_usd=Decimal("1005"),
        stop_loss_bps=50,
        max_spread_pct=0.01,
        max_quote_age_seconds=5.0,
    )

    candidates = await strategy.generate_candidates(
        buying_power_usd=Decimal("1000"),
    )

    assert candidates == []


@pytest.mark.asyncio
async def test_risk_cap_binds_when_stop_wide_and_notional_large() -> None:
    """With a wide stop (5%) and a large notional cap, the risk-based
    formula is the binding constraint. Pins the alternative branch of
    the sizing logic so a future refactor that flips the min() argument
    order is caught.

    Math: ask=100.25, BP=10_000, risk=1%, max_notional=1_000_000,
    stop=500bps.
      risk_dollars          = 10_000 × 0.01      = 100.00
      stop_distance         = 100.25 × 500/10000 = 5.0125
      shares_from_risk      = 100 / 5.0125       ≈ 19.95
      shares_from_notional  = 1_000_000 / 100.25 ≈ 9_975.06
      final = floor( min(19.95, 9_975) )         = 19
      cap_applied = "risk"
    """
    quote = _quote_with_spread(spread_pct=0.005)
    strategy = BaselineMomentumStrategy(
        market_data=_StubMarketData(quote),
        target_symbols=["AAPL"],
        risk_per_trade_pct=0.01,
        max_notional_per_trade_usd=Decimal("1000000"),
        stop_loss_bps=500,
        max_spread_pct=0.01,
        max_quote_age_seconds=5.0,
    )

    candidates = await strategy.generate_candidates(
        buying_power_usd=Decimal("10000"),
    )

    assert len(candidates) == 1
    c = candidates[0]
    assert c.quantity == Decimal("19")
    assert c.decision_inputs["sizing_cap_applied"] == "risk"
