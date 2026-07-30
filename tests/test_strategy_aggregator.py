"""
StrategyAggregator tests — fan-out + per-strategy error isolation.

The aggregator is the single point where one buggy strategy could
silently kill the entire alpha pipeline if its error isolation breaks.
This test pins the contract: a raising strategy is logged and skipped;
healthy strategies still contribute their candidates.
"""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

import pytest

from app.services.auto_trader import TradeCandidate
from app.services.broker_protocol import Quote
from app.strategies.base import StrategyAggregator


def _make_quote(symbol: str = "AAPL") -> Quote:
    now = datetime.now(tz=timezone.utc)
    return Quote(
        symbol=symbol,
        bid_usd=Decimal("100.00"),
        ask_usd=Decimal("100.05"),
        last_usd=Decimal("100.02"),
        volume=100_000,
        quote_status="REALTIME",
        quote_time_utc=now,
        received_at_utc=now,
        raw={},
    )


def _make_candidate(symbol: str = "AAPL") -> TradeCandidate:
    return TradeCandidate(
        symbol=symbol,
        security_type="equity",
        side="long",
        action="open",
        quantity=Decimal("10"),
        limit_price_usd=Decimal("100.05"),
        quote=_make_quote(symbol),
        strategy_tag="test_strategy",
        decision_inputs={},
    )


class _GoodStrategy:
    """Returns a single candidate for the configured symbol. Accepts
    (but ignores) the bankroll kwarg — the test does not exercise
    risk-based sizing, only the aggregator's fan-out + isolation."""

    def __init__(self, symbol: str) -> None:
        self._symbol = symbol

    async def generate_candidates(
        self, *, buying_power_usd: Decimal,
    ) -> list[TradeCandidate]:
        return [_make_candidate(self._symbol)]


class _FailingStrategy:
    """Raises ValueError on every call — simulates a strategy bug."""

    async def generate_candidates(
        self, *, buying_power_usd: Decimal,
    ) -> list[TradeCandidate]:
        raise ValueError("simulated strategy bug")


@pytest.mark.asyncio
async def test_aggregator_isolates_failing_strategy_and_returns_good_candidates() -> None:
    """One strategy raises ValueError; the other returns a candidate.
    The aggregator must return the good candidate AND not crash."""
    aggregator = StrategyAggregator(
        strategies=[_GoodStrategy("AAPL"), _FailingStrategy()],
    )

    candidates = await aggregator.fetch(
        buying_power_usd=Decimal("100000"),
    )

    # The aggregator survived the ValueError and produced exactly the
    # one candidate the healthy strategy emitted.
    assert len(candidates) == 1
    assert candidates[0].symbol == "AAPL"
    assert candidates[0].strategy_tag == "test_strategy"
