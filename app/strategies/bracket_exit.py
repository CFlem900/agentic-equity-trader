"""
BracketExitStrategy — Phase 1 exit strategy with three independent
threshold conditions. The first condition to fire closes the position.

Conditions (any subset can be enabled)
--------------------------------------
1. **Stop loss** (``stop_loss_bps``)
   Close when the position has lost ``stop_loss_bps`` basis points
   relative to ``fill_price_usd``. For longs this means the current
   price has fallen by at least this fraction; for shorts the price
   has risen by at least this fraction.

2. **Take profit** (``take_profit_bps``)
   Mirror of stop loss in the favorable direction.

3. **Time stop** (``time_stop_seconds``)
   Close any position that has been open at least this many seconds,
   measured from ``filled_at``. Acts as a maximum-hold guardrail and
   as the demoable default in sandbox (where stop / target never fire
   because quotes are static).

All three are independently optional. ``None`` disables that condition.
At least one must be enabled or this strategy returns no candidates
(useful behavior: lets the operator turn off the strategy at runtime
without unwiring it).

Forensic compliance
-------------------
Each ExitCandidate's ``decision_inputs`` includes:
- Which condition fired (``reason``)
- The thresholds in effect at decision time (so future post-mortems
  don't have to reconstruct from commit history)
- The price legs and time-held used in the calculation

Quote freshness
---------------
The strategy fetches a fresh quote per position. The downstream
AutoTrader close-side gate re-validates that quote (good/fresh)
before submitting. If the quote fetch fails the position is left
alone for this cycle — bias is toward leaving real positions
unmolested rather than over-trading on stale data.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from app.models.trades import Side, Trade
from app.services.market_data import MarketDataInterface
from app.strategies.exit_base import ExitCandidate


# Use 10_000 (Decimal) so bps→fraction conversion stays in Decimal land
# and we don't introduce float-drift in price comparisons.
_BPS_DIVISOR = Decimal("10000")


class BracketExitStrategy:
    """Stop / target / time-stop bracket exit.

    Constructor parameters are independently optional; pass ``None`` to
    disable a condition. Constructed with ALL three None, this strategy
    is a no-op (returns empty list every cycle). Constructed with one
    or more thresholds, it evaluates them in order:
      stop_loss → take_profit → time_stop
    The first to fire emits an ExitCandidate; subsequent conditions
    are not evaluated (single-reason attribution).
    """

    STRATEGY_TAG = "bracket_exit_v1"

    REASON_STOP_LOSS = "stop_loss"
    REASON_TAKE_PROFIT = "take_profit"
    REASON_TIME_STOP = "time_stop"

    def __init__(
        self,
        *,
        market_data: MarketDataInterface,
        stop_loss_bps: int | None = None,
        take_profit_bps: int | None = None,
        time_stop_seconds: int | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self._market_data = market_data
        self._stop_loss_bps = stop_loss_bps
        self._take_profit_bps = take_profit_bps
        self._time_stop_seconds = time_stop_seconds
        self._log = logger or logging.getLogger(__name__)

    async def evaluate_exits(
        self, open_positions: list[Trade]
    ) -> list[ExitCandidate]:
        if not self._any_condition_enabled():
            return []
        candidates: list[ExitCandidate] = []
        for position in open_positions:
            try:
                candidate = await self._evaluate_position(position)
            except asyncio.CancelledError:
                raise
            except Exception:
                # Per-position isolation: one bad fetch must not stop
                # the others from evaluating. WARNING per the project's
                # logging discipline (handled, not state-corrupting).
                self._log.warning(
                    "exit_strategy_position_failed strategy=%s trade_id=%s "
                    "symbol=%s",
                    self.STRATEGY_TAG, position.id, position.symbol,
                    exc_info=True,
                )
                continue
            if candidate is not None:
                candidates.append(candidate)
        return candidates

    def _any_condition_enabled(self) -> bool:
        return any((
            self._stop_loss_bps is not None,
            self._take_profit_bps is not None,
            self._time_stop_seconds is not None,
        ))

    async def _evaluate_position(
        self, position: Trade
    ) -> ExitCandidate | None:
        # Defensive: a position without fill_price_usd is malformed
        # (status=FILLED implies fill_price_usd is set). Skip rather
        # than fail — investigate via the row's other audit fields.
        if position.fill_price_usd is None or position.filled_at is None:
            self._log.warning(
                "exit_strategy_position_missing_fill_data trade_id=%s "
                "status=%s fill_price=%s filled_at=%s",
                position.id, position.status,
                position.fill_price_usd, position.filled_at,
            )
            return None

        now_utc = datetime.now(tz=timezone.utc)
        time_held_seconds = (now_utc - position.filled_at).total_seconds()

        quote = await self._market_data.get_quote(position.symbol)

        # The "current price" for evaluating stop/target depends on
        # which side we're exiting:
        #   long exit  → we sell into the bid
        #   short exit → we buy at the ask
        # Using the relevant book side keeps stop/target evaluation
        # honest (i.e. matches the price the close would actually be
        # filled at if submitted as a marketable order this instant).
        side = position.side
        if isinstance(side, Side):
            side_str = side.value
        else:
            side_str = str(side)

        current_price = (
            quote.bid_usd if side_str == "long" else quote.ask_usd
        )
        fill_price = position.fill_price_usd

        # Signed move (long view): positive = favorable.
        # For shorts we invert so positive still = favorable.
        raw_move_pct = (current_price - fill_price) / fill_price
        favorable_move_pct = (
            raw_move_pct if side_str == "long" else -raw_move_pct
        )
        favorable_move_bps = favorable_move_pct * _BPS_DIVISOR

        decision_inputs: dict[str, Any] = {
            "trade_id": position.id,
            "side": side_str,
            "fill_price_usd": str(fill_price),
            "current_price_usd": str(current_price),
            "raw_move_pct": float(raw_move_pct),
            "favorable_move_bps": float(favorable_move_bps),
            "time_held_seconds": time_held_seconds,
            "stop_loss_bps_threshold": self._stop_loss_bps,
            "take_profit_bps_threshold": self._take_profit_bps,
            "time_stop_seconds_threshold": self._time_stop_seconds,
            "quote_bid_usd": str(quote.bid_usd),
            "quote_ask_usd": str(quote.ask_usd),
            "quote_last_usd": str(quote.last_usd),
        }

        # Evaluation order: stop_loss > take_profit > time_stop.
        # Risk-management bias — losses should be cut before checking
        # whether time has run out.
        if (
            self._stop_loss_bps is not None
            and favorable_move_bps <= -Decimal(self._stop_loss_bps)
        ):
            return self._build_candidate(
                position=position,
                quote=quote,
                reason=self.REASON_STOP_LOSS,
                decision_inputs=decision_inputs,
            )

        if (
            self._take_profit_bps is not None
            and favorable_move_bps >= Decimal(self._take_profit_bps)
        ):
            return self._build_candidate(
                position=position,
                quote=quote,
                reason=self.REASON_TAKE_PROFIT,
                decision_inputs=decision_inputs,
            )

        if (
            self._time_stop_seconds is not None
            and time_held_seconds >= self._time_stop_seconds
        ):
            return self._build_candidate(
                position=position,
                quote=quote,
                reason=self.REASON_TIME_STOP,
                decision_inputs=decision_inputs,
            )

        return None

    def _build_candidate(
        self,
        *,
        position: Trade,
        quote: Any,
        reason: str,
        decision_inputs: dict[str, Any],
    ) -> ExitCandidate:
        side = position.side
        side_str = side.value if isinstance(side, Side) else str(side)
        qty = (
            position.quantity_shares
            if position.quantity_shares is not None
            else position.quantity_contracts
        )
        decision_inputs = dict(decision_inputs)
        decision_inputs["exit_reason"] = reason
        return ExitCandidate(
            trade_id=position.id,
            symbol=position.symbol,
            side=side_str,
            quantity=qty if qty is not None else Decimal("0"),
            quote=quote,
            reason=reason,
            strategy_tag=self.STRATEGY_TAG,
            decision_inputs=decision_inputs,
        )
