"""
BaselineMomentumStrategy — risk-sized entry strategy.

Phase 1 alpha (intentionally minimal)
-------------------------------------
Iterate a static symbol list. For each symbol with a tight bid-ask
spread (< 1% of last) AND a fresh quote (< max_quote_age_seconds old),
emit a LONG candidate at a marketable limit price (at the ask). Share
count is computed dynamically from the current bankroll via the
`_calculate_quantity` helper:

    risk_dollars    = bankroll × risk_per_trade_pct
    stop_distance   = ask × (stop_loss_bps / 10_000)
    shares_risk     = risk_dollars / stop_distance
    shares_notional = max_notional_per_trade_usd / ask
    final_shares    = floor( min(shares_risk, shares_notional) )

If `stop_loss_bps is None`, the risk denominator is undefined and the
notional cap alone determines the share count.

This is NOT meant to be alpha-positive. Its purpose is to exercise the
end-to-end pipeline (MarketDataService → Strategy → CandidateSource →
AutoTrader cascade → shadow log) so we can validate every component
under real market conditions before plugging in real signals.

Forensic compliance (Section 5.5)
---------------------------------
Every emitted TradeCandidate carries ``decision_inputs`` containing the
exact metrics that drove the decision (``spread_pct``, ``quote_age_sec``,
bid/ask/last snapshot, threshold values). These persist into the
``trades.decision_inputs`` JSON column and let post-mortem analysis
answer "what did this strategy see at the moment it generated this
trade?"

Error isolation
---------------
A single symbol's quote fetch failure (broker 404, rate limit, network
blip — surfaced as ``MarketDataError``) is logged at WARNING and skipped.
The strategy continues to the next symbol. ``asyncio.CancelledError``
propagates so graceful shutdown still works.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from app.services.auto_trader import TradeCandidate
from app.services.market_data import MarketDataInterface
from app.strategies._sizing import calculate_quantity


class BaselineMomentumStrategy:
    """Static symbol list + tight-spread + fresh-quote → LONG signal."""

    STRATEGY_TAG = "baseline_momentum_v1"

    def __init__(
        self,
        *,
        market_data: MarketDataInterface,
        target_symbols: list[str],
        risk_per_trade_pct: float,
        max_notional_per_trade_usd: Decimal,
        stop_loss_bps: int | None,
        max_spread_pct: float = 0.01,           # 1% per spec
        max_quote_age_seconds: float = 5.0,
        logger: logging.Logger | None = None,
    ) -> None:
        self._market_data = market_data
        self._symbols = list(target_symbols)
        self._max_spread_pct = max_spread_pct
        self._max_quote_age_seconds = max_quote_age_seconds
        # Settings.BANKROLL_RISK_PER_TRADE_PCT is a float; lift to Decimal
        # via str() to dodge float-repr drift (Decimal(0.01) yields
        # Decimal('0.010000000000000000208166817...') — wrong for money).
        self._risk_per_trade_pct = Decimal(str(risk_per_trade_pct))
        self._max_notional_per_trade_usd = max_notional_per_trade_usd
        # Mirrors Settings.EXIT_STOP_LOSS_BPS — the SAME value the exit
        # strategy uses for the actual stop. The coupling is deliberate:
        # sizing against a stop that doesn't match the real exit policy
        # is incoherent. If you ever need to decouple (e.g., to size
        # against a wider 'planning' stop than the actual hard stop), add
        # an ENTRY_SIZING_STOP_BPS to Settings instead of editing here.
        self._stop_loss_bps = stop_loss_bps
        self._log = logger or logging.getLogger(__name__)

    async def generate_candidates(
        self, *, buying_power_usd: Decimal,
    ) -> list[TradeCandidate]:
        """Emit LONG candidates for the configured universe. Sizing is
        computed per-candidate against `buying_power_usd` — the snapshot
        the AutoTrader took at the start of this cycle."""
        candidates: list[TradeCandidate] = []
        for symbol in self._symbols:
            try:
                candidate = await self._evaluate_symbol(
                    symbol, buying_power_usd=buying_power_usd,
                )
            except asyncio.CancelledError:
                # Cooperative shutdown — propagate, don't swallow.
                raise
            except Exception:
                # Per-symbol error isolation. One bad ticker (404,
                # MarketDataError, parse error, ...) must NOT abort
                # signal generation for the rest of the universe.
                # WARNING per logging-level discipline (handled, not
                # state-corrupting).
                self._log.warning(
                    "strategy_symbol_failed strategy=%s symbol=%s",
                    self.STRATEGY_TAG, symbol,
                    exc_info=True,
                )
                continue
            if candidate is not None:
                candidates.append(candidate)
        return candidates

    async def _evaluate_symbol(
        self,
        symbol: str,
        *,
        buying_power_usd: Decimal,
    ) -> TradeCandidate | None:
        """Fetch the quote, evaluate entry filters, return a candidate
        or None. None means "no signal this cycle" — NOT an error.
        Errors propagate to the caller for the per-symbol try/except."""
        quote = await self._market_data.get_quote(symbol)

        # Defensive: a zero last price means we can't compute spread_pct.
        # Treat as "no signal" rather than fault — the cascade will
        # reject it on bad_quote anyway, but we'd rather not even
        # generate the candidate.
        if quote.last_usd <= 0:
            return None

        spread = quote.ask_usd - quote.bid_usd
        spread_pct = float(spread / quote.last_usd)
        quote_age_sec = (
            datetime.now(tz=timezone.utc) - quote.received_at_utc
        ).total_seconds()

        # Entry filters
        if spread_pct >= self._max_spread_pct:
            return None
        if quote_age_sec > self._max_quote_age_seconds:
            return None

        # Risk-based sizing. Returns Decimal('0') when no valid size can
        # be derived (bankroll too small, stop too wide, or pathological
        # arithmetic edge case) — we skip rather than emit a zero-share
        # order that the broker would reject anyway.
        quantity, sizing_inputs = self._calculate_quantity(
            ask_usd=quote.ask_usd, buying_power_usd=buying_power_usd,
        )
        if quantity <= 0:
            return None

        # Decision inputs — persisted into trades.decision_inputs JSON.
        # Section 5.5: every input to every decision must be persisted.
        # Includes both the threshold values and the raw price legs so
        # post-mortem analysis can re-derive the decision without the
        # quote.raw payload (which the trade row doesn't carry).
        # Decimals are stringified because JSON doesn't natively support
        # them (precision-safe round-trip).
        decision_inputs: dict[str, Any] = {
            "spread_pct": spread_pct,
            "quote_age_sec": quote_age_sec,
            "bid_usd": str(quote.bid_usd),
            "ask_usd": str(quote.ask_usd),
            "last_usd": str(quote.last_usd),
            "max_spread_pct_threshold": self._max_spread_pct,
            "max_quote_age_seconds_threshold": self._max_quote_age_seconds,
            **sizing_inputs,
        }

        return TradeCandidate(
            symbol=symbol,
            security_type="equity",
            side="long",
            action="open",
            quantity=quantity,
            # Marketable limit at the offer — fills like a market order
            # in normal conditions but caps slippage on a fast move. The
            # cascade's downstream gates (margin cap, buying power, PDT,
            # already-in-position) still apply.
            limit_price_usd=quote.ask_usd,
            quote=quote,
            strategy_tag=self.STRATEGY_TAG,
            decision_inputs=decision_inputs,
        )

    def _calculate_quantity(
        self,
        *,
        ask_usd: Decimal,
        buying_power_usd: Decimal,
    ) -> tuple[Decimal, dict[str, Any]]:
        """Thin wrapper around the shared sizing helper. Preserves the
        existing test interface (tests/test_baseline_momentum.py still
        calls strategy._calculate_quantity) while delegating to the
        canonical implementation in app.strategies._sizing — so
        PredictiveMLStrategy computes shares identically from the same
        inputs."""
        return calculate_quantity(
            ask_usd=ask_usd,
            buying_power_usd=buying_power_usd,
            risk_per_trade_pct=self._risk_per_trade_pct,
            max_notional_per_trade_usd=self._max_notional_per_trade_usd,
            stop_loss_bps=self._stop_loss_bps,
        )
