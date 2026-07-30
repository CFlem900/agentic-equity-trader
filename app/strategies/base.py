"""
Strategy contract + aggregator.

Strategies emit TradeCandidates per cycle. They are responsible ONLY
for signal generation — risk gates, sizing caps, PDT compliance, and
shadow-vs-live routing are all enforced downstream by the AutoTrader
cascade. This split keeps strategy code focused on alpha and lets the
risk infrastructure evolve independently.

The StrategyAggregator wraps a list of strategies into a single
CandidateSource that the AutoTrader consumes. Strategies run
concurrently via asyncio.gather; one strategy's failure does NOT abort
the cycle — failures log at WARNING and that strategy contributes zero
candidates for the cycle. asyncio.CancelledError is re-raised so
graceful shutdown still propagates.
"""
from __future__ import annotations

import asyncio
import logging
from decimal import Decimal
from typing import Protocol, runtime_checkable

from app.services.auto_trader import TradeCandidate


@runtime_checkable
class StrategyInterface(Protocol):
    """A strategy emits a list of TradeCandidates per cycle. Each
    candidate is later filtered through the AutoTrader's pre-trade
    cascade (data-quality + risk gates) before being submitted to the
    broker (or shadow-logged if LIVE_TRADING_ENABLED is False)."""

    async def generate_candidates(
        self, *, buying_power_usd: Decimal,
    ) -> list[TradeCandidate]: ...


class StrategyAggregator:
    """Adapter: ``list[StrategyInterface]`` → ``CandidateSource`` for the
    AutoTrader.

    Fan-out: runs every strategy's ``generate_candidates()`` concurrently
    via ``asyncio.gather``. Flattens the resulting lists into a single
    candidate list for the cascade.

    Failure isolation: if one strategy raises (KeyError, network blip,
    bug), the others still contribute. The failed strategy is logged at
    WARNING and produces zero candidates for that cycle.
    ``asyncio.CancelledError`` is RE-RAISED — graceful shutdown must
    propagate to the parent task.
    """

    def __init__(
        self,
        strategies: list[StrategyInterface],
        *,
        logger: logging.Logger | None = None,
    ) -> None:
        self._strategies = list(strategies)
        self._log = logger or logging.getLogger(__name__)

    async def fetch(
        self, *, buying_power_usd: Decimal,
    ) -> list[TradeCandidate]:
        """Implements ``CandidateSource.fetch``. Concurrent fan-out +
        flatten with per-strategy error isolation."""
        # `buying_power_usd` is the bankroll the AutoTrader snapshotted
        # at the start of THIS cycle. It is passed through to every
        # strategy so risk-based sizing is computed against the same
        # bankroll the downstream cascade will gate against — keeps
        # the entry path internally consistent within a cycle.
        results = await asyncio.gather(
            *[
                s.generate_candidates(buying_power_usd=buying_power_usd)
                for s in self._strategies
            ],
            return_exceptions=True,
        )

        candidates: list[TradeCandidate] = []
        for strategy, result in zip(self._strategies, results):
            if isinstance(result, asyncio.CancelledError):
                # CancelledError is a BaseException subclass; isolate it
                # BEFORE the broad isinstance(..., BaseException) check
                # so shutdown doesn't get silently swallowed.
                raise result
            if isinstance(result, BaseException):
                self._log.warning(
                    "strategy_aggregator_strategy_failed name=%s",
                    type(strategy).__name__,
                    exc_info=result,
                )
                continue
            candidates.extend(result)
        return candidates
