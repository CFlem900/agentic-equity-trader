"""
Exit strategy contract + aggregator.

Exit strategies are the dual of entry strategies: instead of generating
buy/sell signals for new positions, they look at existing open positions
(status=FILLED rows) and decide when each one should be closed.

Symmetry with the entry pattern (app/strategies/base.py)
--------------------------------------------------------
- ``ExitStrategyInterface`` mirrors ``StrategyInterface`` — strategies
  emit candidates; risk gates and broker submission are downstream
  concerns owned by the AutoTrader cascade.
- ``ExitAggregator`` mirrors ``StrategyAggregator`` — concurrent
  fan-out, per-strategy error isolation, ``CancelledError``-propagating.

Why this is a separate Protocol (not reusing StrategyInterface)
---------------------------------------------------------------
Entry strategies emit ``TradeCandidate``s (action='open'). Exit
strategies emit ``ExitCandidate``s (always action='close'). They have
different decision inputs (positions vs. universe) and different
identifiers (entry candidates have no trade_id yet; exit candidates
reference an existing trade row by id). A single Protocol would either
need a union return type or a degenerate "evaluate" method that takes
positions as an optional argument — both worse than a dedicated
Protocol.

Forensic compliance (Section 5.5)
---------------------------------
Each ``ExitCandidate`` carries ``decision_inputs`` — a dict of the
exact metrics that drove the exit decision (stop_loss_distance_bps,
time_held_seconds, current_quote, ...). Persisted into the audit log
as an addendum to the existing trade row (status transitions
FILLED -> CLOSED) so the row's lifecycle is fully reconstructable.
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Protocol, runtime_checkable

from app.models.trades import Trade
from app.services.broker_protocol import Quote


@dataclass(frozen=True)
class ExitCandidate:
    """A signal to close one existing open position.

    ``trade_id`` references the row in the audit log (status=FILLED at
    the moment the candidate was emitted). The AutoTrader fetches the
    row by id, places the close order, and updates it to CLOSED in
    place — preserving the round-trip-per-row schema.

    ``quote`` is the quote snapshot used to make the decision; the
    AutoTrader may re-fetch when actually submitting the close (or
    not — Phase 1 uses this same quote for forensic record AND for
    synthetic-fill pricing).

    ``reason`` is the exit-strategy's tag for why this trade should
    close — e.g. ``'time_stop'``, ``'stop_loss'``, ``'take_profit'``,
    or any strategy-specific signal name. Persisted into
    ``decision_inputs['exit_reason']`` so per-reason hit rates are
    queryable.
    """
    trade_id: int
    symbol: str
    side: str                       # 'long' | 'short' — copied from open row
    quantity: Decimal               # full-position close in Phase 1
    quote: Quote
    reason: str
    strategy_tag: str               # e.g. "bracket_exit_v1"
    decision_inputs: dict[str, Any]


@runtime_checkable
class ExitStrategyInterface(Protocol):
    """An exit strategy is handed the current open positions and
    returns a list of ExitCandidates — one per position that should
    close this cycle. Returning an empty list ("nothing to close")
    is the steady state."""

    async def evaluate_exits(
        self, open_positions: list[Trade]
    ) -> list[ExitCandidate]: ...


class ExitAggregator:
    """Adapter: ``list[ExitStrategyInterface]`` → single fetch surface
    for the AutoTrader exit cycle.

    Concurrent fan-out via ``asyncio.gather``. Per-strategy failure is
    isolated: one strategy's exception logs at WARNING and contributes
    zero exit candidates for the cycle; the others still get evaluated.
    ``asyncio.CancelledError`` is RE-RAISED so graceful shutdown
    propagates.

    Same shape as StrategyAggregator so reading one tells you how the
    other works.
    """

    def __init__(
        self,
        strategies: list[ExitStrategyInterface],
        *,
        logger: logging.Logger | None = None,
    ) -> None:
        self._strategies = list(strategies)
        self._log = logger or logging.getLogger(__name__)

    async def fetch(
        self, open_positions: list[Trade]
    ) -> list[ExitCandidate]:
        if not self._strategies or not open_positions:
            return []
        results = await asyncio.gather(
            *[s.evaluate_exits(open_positions) for s in self._strategies],
            return_exceptions=True,
        )
        candidates: list[ExitCandidate] = []
        for strategy, result in zip(self._strategies, results):
            if isinstance(result, asyncio.CancelledError):
                # CancelledError is a BaseException subclass; pull it
                # out before the broad isinstance check below or
                # shutdown gets silently swallowed.
                raise result
            if isinstance(result, BaseException):
                self._log.warning(
                    "exit_aggregator_strategy_failed name=%s",
                    type(strategy).__name__,
                    exc_info=result,
                )
                continue
            candidates.extend(result)
        return candidates
