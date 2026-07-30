"""
PredictiveMLStrategy — ML-driven entry strategy.

Architecture
------------
On each `generate_candidates` cycle, per symbol:

  1. Async I/O: fetch OHLCV bars (MarketDataInterface.get_bars) and
     the current top-of-book quote (MarketDataInterface.get_quote).
  2. CPU offload: feature engineering + model.predict() run in the
     default asyncio ThreadPoolExecutor via loop.run_in_executor(None,
     _compute_features_and_predict, bars). This is CRITICAL — see the
     section below.
  3. Threshold: if the probability returned by the model exceeds
     `probability_threshold`, generate a LONG TradeCandidate sized by
     the shared risk-based sizing helper (app.strategies._sizing).

Why the executor offload is critical
------------------------------------
The single-worker event loop runs the AutoTrader cascade, the exit
loop, the bankroll sweep, the drawdown monitor, AND the loop
watchdog. A blocking `model.predict()` call (XGBoost, sklearn, PyTorch
— all CPU-bound, synchronous) would freeze ALL of these. The loop
watchdog (asyncio_loop_watchdog in app/main.py) would fire WARNING
after 500 ms. Worse: the exit loop wouldn't tick, so time-stops
wouldn't fire — the exact failure mode the 2026-05-21 audit caught.

`loop.run_in_executor(None, sync_fn, *args)` schedules `sync_fn` in
the default ThreadPoolExecutor (a thread pool with capacity
min(32, cpu_count + 4)) and returns an awaitable. The event loop
remains free during the call. The thread does the math; the loop
keeps scheduling.

Model thread-safety caveat
--------------------------
With single-worker FastAPI + the current sequential per-symbol
iteration in `generate_candidates`, we never call `model.predict()`
concurrently — so the model need not be thread-safe. If a future
refactor parallelizes symbol evaluation with `asyncio.gather`, the
executor calls would be concurrent — at that point either the
operator's model must be thread-safe (most sklearn/xgboost trained
models are read-only-after-fit and effectively safe; PyTorch is
model-specific), OR the strategy needs its own executor with
max_workers=1.

Model duck-typing
-----------------
The `model` argument can be ANY object with a `.predict(features)`
method returning either:
  - A single probability scalar (float in [0, 1]), OR
  - An array/list of probabilities (the strategy reads the first).

sklearn classifiers return CLASS LABELS from `.predict()` — operators
using sklearn should pre-wrap as a small adapter:

    class _SklearnProbaAdapter:
        def __init__(self, clf): self._clf = clf
        def predict(self, X): return self._clf.predict_proba(X)[:, 1]

    strategy = PredictiveMLStrategy(
        model=_SklearnProbaAdapter(my_clf),
        ...,
    )

XGBoost binary classifiers return probabilities from `.predict()`
directly; no wrapping needed.

Model loading
-------------
Constructor accepts EXACTLY ONE of:
  - `model`: a pre-loaded model object, OR
  - `model_path`: a pickle file path; loaded lazily at __init__.

Both-None or both-set raises ValueError at construction.

Feature engineering (Phase 1 template)
--------------------------------------
Three example features using stdlib `statistics` so this works on
the current venv (no numpy/pandas dependency):

  - feature_return_5m: cumulative pct return over the last 5 bars
  - feature_volatility_5m: stddev of returns over the last 5 bars
  - feature_volume_ratio: latest-bar volume / mean of last 10 bars

Production strategies will swap these for numpy/pandas/talib-driven
features. The point of this class is the ARCHITECTURE (executor
offload + forensic recording) — the math is the template.

Forensic compliance (Section 5.5)
---------------------------------
Every emitted TradeCandidate's `decision_inputs` carries:

  - model_version           (operator-set tag)
  - prediction_probability  (float; what the model said)
  - probability_threshold   (float; what the strategy required)
  - feature_*               (every input feature's value)
  - sizing_*                (every sizing input + which cap won)
  - bid_usd / ask_usd / last_usd (price snapshot)

One JSON blob carries the entire decision rationale, so post-mortem
answers "why did this trade fire?" from the audit row alone.

Error isolation
---------------
Same per-symbol try/except as BaselineMomentumStrategy:
`MarketDataError`, model errors, statistics errors all log at
WARNING and skip the symbol — the rest of the universe still
evaluates. `asyncio.CancelledError` propagates for graceful shutdown.
"""
from __future__ import annotations

import asyncio
import logging
import statistics
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

from app.services.auto_trader import TradeCandidate
from app.services.broker_protocol import Bar
from app.services.market_data import MarketDataInterface
from app.strategies._sizing import calculate_quantity


# Minimum bars required to compute all three example features:
#   - feature_return_5m needs at least 5 returns (6 bars)
#   - feature_volatility_5m needs at least 5 returns (6 bars)
#   - feature_volume_ratio needs at least 10 bars
# Strictest constraint wins → 11 bars (10 + 1 for the diff that
# produces returns). Bars below this → strategy skips the symbol.
_MIN_BARS_FOR_FEATURES = 11


@runtime_checkable
class ModelProtocol(Protocol):
    """Duck-type for the model argument. Any object with
    `.predict(features) → probability(ies)` satisfies it."""

    def predict(self, features: Any) -> Any: ...


class PredictiveMLStrategy:
    """ML-driven LONG entry strategy with executor-offloaded inference."""

    STRATEGY_TAG = "predictive_ml_v1"

    def __init__(
        self,
        *,
        market_data: MarketDataInterface,
        target_symbols: list[str],
        risk_per_trade_pct: float,
        max_notional_per_trade_usd: Decimal,
        stop_loss_bps: int | None,
        model: ModelProtocol | None = None,
        model_path: str | Path | None = None,
        model_version: str = "unspecified-v0",
        probability_threshold: float = 0.65,
        timeframe: str = "5m",
        lookback: int = 30,
        max_quote_age_seconds: float = 5.0,
        logger: logging.Logger | None = None,
    ) -> None:
        # Exactly one of model / model_path must be set.
        if (model is None) == (model_path is None):
            raise ValueError(
                "PredictiveMLStrategy requires exactly one of `model` "
                "(pre-loaded object) or `model_path` (pickle file). "
                f"Got: model={'set' if model is not None else 'None'}, "
                f"model_path={model_path}"
            )
        if model is None:
            import pickle
            with open(model_path, "rb") as f:  # type: ignore[arg-type]
                model = pickle.load(f)

        self._model: ModelProtocol = model           # type: ignore[assignment]
        self._model_version = model_version
        self._probability_threshold = float(probability_threshold)
        self._market_data = market_data
        self._symbols = list(target_symbols)
        self._timeframe = timeframe
        self._lookback = lookback
        self._max_quote_age_seconds = max_quote_age_seconds
        # Lift risk_per_trade_pct float → Decimal via str() to dodge
        # float-repr drift (same convention as BaselineMomentumStrategy).
        self._risk_per_trade_pct = Decimal(str(risk_per_trade_pct))
        self._max_notional_per_trade_usd = max_notional_per_trade_usd
        self._stop_loss_bps = stop_loss_bps
        self._log = logger or logging.getLogger(__name__)

    async def generate_candidates(
        self, *, buying_power_usd: Decimal,
    ) -> list[TradeCandidate]:
        """Emit LONG candidates for the configured universe. Sizing is
        computed per-candidate against `buying_power_usd` — the
        snapshot the AutoTrader took at the start of this cycle."""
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
                # MarketDataError, model exception, parse error, ...)
                # must NOT abort signal generation for the rest of the
                # universe. WARNING per logging-level discipline
                # (handled, not state-corrupting).
                self._log.warning(
                    "ml_strategy_symbol_failed strategy=%s symbol=%s",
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
        """Fetch bars + quote, run inference in executor, threshold,
        size, and build candidate."""
        # ── Async I/O ────────────────────────────────────────────────
        bars = await self._market_data.get_bars(
            symbol, self._timeframe, self._lookback,
        )
        quote = await self._market_data.get_quote(symbol)

        # Defensive: bad quote → no candidate. The cascade would drop
        # it anyway on bad_quote, but skipping early saves an executor
        # round-trip.
        if quote.last_usd <= 0:
            return None
        quote_age_sec = (
            datetime.now(tz=timezone.utc) - quote.received_at_utc
        ).total_seconds()
        if quote_age_sec > self._max_quote_age_seconds:
            return None

        if len(bars) < _MIN_BARS_FOR_FEATURES:
            # MarketDataInterface.get_bars is supposed to fail-closed
            # if it can't return `lookback` bars, but check anyway —
            # a future backtest driver might return fewer.
            self._log.warning(
                "ml_strategy_insufficient_bars symbol=%s got=%d need=%d",
                symbol, len(bars), _MIN_BARS_FOR_FEATURES,
            )
            return None

        # ── CPU offload (CRITICAL) ──────────────────────────────────
        # Feature engineering + model.predict() run in the default
        # ThreadPoolExecutor. The event loop is free to schedule the
        # exit loop, watchdog ticks, and other strategies during the
        # call. Without this, model.predict() would block the loop
        # and trip the loop watchdog (>500 ms slip → WARNING) and
        # potentially miss exit-loop ticks.
        loop = asyncio.get_running_loop()
        probability, feature_values = await loop.run_in_executor(
            None,                              # default ThreadPoolExecutor
            self._compute_features_and_predict,
            bars,
        )

        # ── Threshold gate ──────────────────────────────────────────
        if probability < self._probability_threshold:
            return None

        # ── Risk-based sizing ───────────────────────────────────────
        quantity, sizing_inputs = calculate_quantity(
            ask_usd=quote.ask_usd,
            buying_power_usd=buying_power_usd,
            risk_per_trade_pct=self._risk_per_trade_pct,
            max_notional_per_trade_usd=self._max_notional_per_trade_usd,
            stop_loss_bps=self._stop_loss_bps,
        )
        if quantity <= 0:
            return None

        # ── Forensic decision_inputs ────────────────────────────────
        # One JSON blob carries the full decision rationale:
        # what the model saw, what it said, what the threshold was,
        # which sizing cap won, and the price snapshot.
        decision_inputs: dict[str, Any] = {
            "model_version": self._model_version,
            "prediction_probability": probability,
            "probability_threshold": self._probability_threshold,
            "timeframe": self._timeframe,
            "lookback": self._lookback,
            "bid_usd": str(quote.bid_usd),
            "ask_usd": str(quote.ask_usd),
            "last_usd": str(quote.last_usd),
            "quote_status": quote.quote_status,
            "quote_age_sec": quote_age_sec,
            **feature_values,    # feature_return_5m, _volatility_5m, _volume_ratio
            **sizing_inputs,     # full sizing trail incl. cap_applied
        }

        return TradeCandidate(
            symbol=symbol,
            security_type="equity",
            side="long",
            action="open",
            quantity=quantity,
            # Marketable limit at the offer — same convention as
            # BaselineMomentumStrategy and the live broker fill path.
            limit_price_usd=quote.ask_usd,
            quote=quote,
            strategy_tag=self.STRATEGY_TAG,
            decision_inputs=decision_inputs,
        )

    def _compute_features_and_predict(
        self, bars: list[Bar],
    ) -> tuple[float, dict[str, float]]:
        """SYNCHRONOUS. Runs in the default ThreadPoolExecutor — never
        called directly from the async path. Pure function of bars.

        Returns ``(probability, feature_values_dict)`` so the awaiting
        coroutine gets both the model output AND the inputs it was
        derived from in a single round-trip.

        Bars guaranteed by caller to have len >= _MIN_BARS_FOR_FEATURES.
        """
        closes = [float(b.close) for b in bars]
        volumes = [b.volume for b in bars]

        # Per-bar returns. Length = len(bars) - 1.
        returns = [
            (closes[i] - closes[i - 1]) / closes[i - 1]
            for i in range(1, len(closes))
        ]

        feature_return_5m = sum(returns[-5:])
        feature_volatility_5m = statistics.stdev(returns[-5:])
        feature_volume_ratio = volumes[-1] / (sum(volumes[-10:]) / 10)

        # Feature vector: shape (1, n_features). Most ML libraries
        # accept this 2D form (sklearn, xgboost, pytorch all do).
        features = [[
            feature_return_5m,
            feature_volatility_5m,
            feature_volume_ratio,
        ]]

        prediction = self._model.predict(features)

        # Normalize: scalar return OR array-like return → float
        # in [0, 1]. Operators wrapping sklearn classifiers via the
        # predict_proba adapter (see class docstring) will get an
        # array; operators using a custom scoring function may
        # return a scalar. Both paths handled.
        if hasattr(prediction, "__len__"):
            probability = float(prediction[0])
        else:
            probability = float(prediction)

        return probability, {
            "feature_return_5m": feature_return_5m,
            "feature_volatility_5m": feature_volatility_5m,
            "feature_volume_ratio": feature_volume_ratio,
        }
