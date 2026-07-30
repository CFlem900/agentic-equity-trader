"""
DrawdownManager — phantom-trip defenses for the equity-based killswitch.

Why this module exists
----------------------
External broker data is unreliable. APIs drop out, pending settlements
read as $0, real-time NAV calculations lag intraday flows. A naive
"trip the killswitch as soon as equity falls X% from peak" implementation
will fire on every transient zero from the broker, force manual re-arming,
and destroy the audit-clean operational posture.

This module implements the four required defenses (Prompt 4 spec):

  1. Multi-sample confirmation — the killswitch only latches after
     `required_consecutive_breaches` cycles below the threshold IN A ROW.
     A single transient drop is recorded but does not trip.

  2. Cross-validation — if broker-reported equity is suspiciously low
     (≤ `suspect_equity_floor_usd`) WHILE we hold open positions in our
     own audit DB, the equity sample is treated as broker-side noise:
     the trip is bypassed, the peak is still updated, a WARNING is logged.

  3. Init grace period — for the first `init_grace_seconds` after
     `start()`, killswitch checks are skipped entirely. Prevents trips
     from boot-time half-loaded balances.

  4. Caller bypass — callers that pre-detect bad data can pass
     `run_killswitch_check=False` to update the peak without risking a
     trip. Logged at WARNING with the reason.

Once latched, the killswitch is permanent for the life of the process.
Re-arming is an explicit operator action — there is no "auto-recovery"
path on purpose.
"""
from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from decimal import Decimal

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.models.trades import Trade, TradeStatus


@dataclass(frozen=True)
class DrawdownState:
    """Snapshot of the manager's state, for telemetry and tests."""
    peak_equity_usd: Decimal
    last_equity_usd: Decimal
    consecutive_breach_count: int
    killswitch_latched: bool
    in_grace_period: bool


class DrawdownManager:
    """Equity-based killswitch with phantom-trip defenses.

    Construct with a Settings instance and an async session factory (used
    for the cross-validation position-count query). Call `start()` once
    when the trading process boots; then call `update_peak_equity(...)`
    on every cycle.
    """

    def __init__(
        self,
        *,
        settings: Settings,
        session_factory: async_sessionmaker[AsyncSession],
        max_drawdown_pct: float | None = None,
        required_consecutive_breaches: int = 2,
        init_grace_seconds: float = 60.0,
        suspect_equity_floor_usd: Decimal = Decimal("1.0"),
        logger: logging.Logger | None = None,
    ) -> None:
        self._settings = settings
        self._session_factory = session_factory
        # Threshold can be overridden in the constructor for tests; otherwise
        # comes from Settings.MAX_DRAWDOWN_PCT.
        self._threshold_pct = (
            max_drawdown_pct
            if max_drawdown_pct is not None
            else settings.MAX_DRAWDOWN_PCT
        )
        self._required_consecutive_breaches = required_consecutive_breaches
        self._init_grace_seconds = init_grace_seconds
        self._suspect_equity_floor = suspect_equity_floor_usd
        self._log = logger or logging.getLogger(__name__)

        self._peak_equity = Decimal("0")
        self._last_equity = Decimal("0")
        self._consecutive_breach_count = 0
        self._killswitch_latched = False
        self._started_at_monotonic: float | None = None
        # Async lock so simultaneous update_peak_equity calls (e.g., from
        # a stale producer + a fresh one) cannot interleave and corrupt
        # the breach-streak math.
        self._lock = asyncio.Lock()

    # ── Lifecycle ────────────────────────────────────────────────────────
    def start(self) -> None:
        """Mark the process start. Must be called before update_peak_equity.
        Uses time.monotonic() so wall-clock jumps cannot extend or shorten
        the grace window."""
        self._started_at_monotonic = time.monotonic()
        self._log.info(
            "drawdown_manager_started threshold_pct=%.4f grace_seconds=%.0f required_breaches=%d",
            self._threshold_pct,
            self._init_grace_seconds,
            self._required_consecutive_breaches,
        )

    @property
    def killswitch_engaged(self) -> bool:
        """Latching property — once True, stays True for process lifetime."""
        return self._killswitch_latched

    def state(self) -> DrawdownState:
        return DrawdownState(
            peak_equity_usd=self._peak_equity,
            last_equity_usd=self._last_equity,
            consecutive_breach_count=self._consecutive_breach_count,
            killswitch_latched=self._killswitch_latched,
            in_grace_period=self._in_grace_period(),
        )

    def _in_grace_period(self) -> bool:
        if self._started_at_monotonic is None:
            return True  # not started → effectively still booting
        return (
            time.monotonic() - self._started_at_monotonic
            < self._init_grace_seconds
        )

    # ── Main entry point ─────────────────────────────────────────────────
    async def update_peak_equity(
        self,
        current_equity: float | Decimal,
        run_killswitch_check: bool = True,
    ) -> bool:
        """Record an equity sample. Returns True if the killswitch is
        currently engaged (freshly latched OR previously latched).

        Phantom-trip defenses applied IN ORDER:
          1. Init grace period — bypass entirely.
          2. Caller bypass — `run_killswitch_check=False` updates the
             peak only and logs WARNING.
          3. Cross-validation — if equity ≤ floor with open positions,
             bypass the trip and log WARNING.
          4. Multi-sample confirmation — must breach threshold for
             `required_consecutive_breaches` consecutive cycles to latch.
        """
        async with self._lock:
            current = Decimal(str(current_equity))
            self._last_equity = current

            # ── Defense 1: init grace period ────────────────────────────
            if self._in_grace_period():
                self._update_peak(current)
                self._log.info(
                    "drawdown_grace_period_skip current_usd=%s peak_usd=%s",
                    current, self._peak_equity,
                )
                return self._killswitch_latched

            # ── Defense 2: caller-requested bypass ──────────────────────
            if not run_killswitch_check:
                self._update_peak(current)
                self._log.warning(
                    "drawdown_killswitch_bypassed reason=caller_requested "
                    "current_usd=%s peak_usd=%s",
                    current, self._peak_equity,
                )
                return self._killswitch_latched

            # ── Defense 3: cross-validation against open positions ──────
            # If equity is suspiciously low BUT we hold positions, the
            # equity sample is broker-side noise. Update peak (a stale
            # zero can't lower the peak anyway) and bypass.
            if current <= self._suspect_equity_floor:
                open_positions = await self._count_open_positions()
                if open_positions > 0:
                    self._update_peak(current)
                    self._log.warning(
                        "drawdown_killswitch_bypassed reason=cross_validation_suspect "
                        "current_usd=%s open_positions=%d",
                        current, open_positions,
                    )
                    return self._killswitch_latched

            # ── Defense 4: multi-sample confirmation ───────────────────
            self._update_peak(current)

            if self._peak_equity <= 0:
                # No peak established yet — nothing meaningful to compare.
                return self._killswitch_latched

            drawdown_pct = float(
                (self._peak_equity - current) / self._peak_equity
            )

            if drawdown_pct < self._threshold_pct:
                # Above (or at) threshold — recovery (or never breached).
                # A single bounce above resets the streak.
                if self._consecutive_breach_count > 0:
                    self._log.info(
                        "drawdown_breach_streak_reset previous_count=%d "
                        "current_usd=%s peak_usd=%s drawdown_pct=%.4f",
                        self._consecutive_breach_count, current,
                        self._peak_equity, drawdown_pct,
                    )
                self._consecutive_breach_count = 0
                return self._killswitch_latched

            # Below threshold this cycle — increment streak.
            self._consecutive_breach_count += 1
            self._log.warning(
                "drawdown_threshold_breach count=%d/%d current_usd=%s "
                "peak_usd=%s drawdown_pct=%.4f",
                self._consecutive_breach_count,
                self._required_consecutive_breaches,
                current, self._peak_equity, drawdown_pct,
            )

            if (
                self._consecutive_breach_count
                >= self._required_consecutive_breaches
            ):
                if not self._killswitch_latched:
                    self._killswitch_latched = True
                    # ERROR — this is exactly the pipeline-halting state
                    # corruption case (per logging-level discipline).
                    # Trading stops until manual re-arm.
                    self._log.error(
                        "drawdown_killswitch_latched current_usd=%s "
                        "peak_usd=%s drawdown_pct=%.4f breaches=%d",
                        current, self._peak_equity, drawdown_pct,
                        self._consecutive_breach_count,
                    )

            return self._killswitch_latched

    # ── Internals ────────────────────────────────────────────────────────
    def _update_peak(self, current: Decimal) -> None:
        if current > self._peak_equity:
            self._peak_equity = current

    async def _count_open_positions(self) -> int:
        """Count rows in `trades` we believe represent open positions:
        status IN (SUBMITTED, FILLED) AND exit_price_usd IS NULL.

        This is intentionally simple — partial-fill / multi-leg accounting
        is a separate state machine (future prompt). For phantom-trip
        cross-validation the coarse count is exactly what we need: any
        held position invalidates a $0 broker reading."""
        async with self._session_factory() as session:
            stmt = (
                select(func.count())
                .select_from(Trade)
                .where(
                    Trade.status.in_(
                        [TradeStatus.SUBMITTED, TradeStatus.FILLED]
                    ),
                    Trade.exit_price_usd.is_(None),
                )
            )
            result = await session.execute(stmt)
            return int(result.scalar_one())
