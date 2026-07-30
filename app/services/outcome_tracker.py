"""
OutcomeTracker — empirical win-rate / ROI / sample-size cache per cohort.

Section 7.7 of the build briefing
---------------------------------
Strategies don't promote themselves to size up; the OUTCOME does. Every
five minutes (configurable) this service rolls up CLOSED trades from
the audit log, groups them by (strategy_tag, security_type, side), and
caches the realized hit rate, sample size, and gross realized PnL per
cohort.

The execution engine queries get_metrics(cohort_key) on the hot path —
a synchronous dict.get against the in-memory cache. NO DB hit on the
trading critical path.

Cohort granularity (Phase 1)
----------------------------
(strategy_tag, security_type, side). Intentionally coarse. Finer slicing
(per-symbol, per-vol-regime, per-time-of-day) needs a dedicated
analytics service — sample-size pressure makes it post-Phase-1 work.

Empty-cohort policy
-------------------
A cohort with zero CLOSED trades returns zeros across the board, NOT a
missing entry. This lets the cascade apply uniform decision logic
("only size up cohorts with N≥30 and win_rate≥0.55") without special-
casing the not-yet-traded case at every call site. KeyError would force
every consumer into defensive lookups; a sentinel keeps reads clean.

Refresh resilience
------------------
A failed refresh logs at WARNING and the loop survives — the cache
keeps its last good values rather than reverting to empty. Stale data
beats no data; the operator sees the WARNING and investigates. The
last_refresh_at property surfaces the staleness for telemetry.
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal

from sqlalchemy import case, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.trades import SecurityType, Side, Trade, TradeStatus


# ──────────────────────────────────────────────────────────────────────────
# Cohort DTOs
# ──────────────────────────────────────────────────────────────────────────
@dataclass(frozen=True)
class CohortKey:
    """Composite key identifying a cohort of comparable trades.

    Phase 1 granularity: (strategy_tag, security_type, side). Frozen so
    it's hashable and usable as a dict key. Field types are plain strings
    rather than the SQLAlchemy enums so cohort keys can be compared with
    string literals at call sites without enum imports."""
    strategy_tag: str
    security_type: str          # 'equity' | 'option'
    side: str                   # 'long' | 'short'


@dataclass(frozen=True)
class CohortMetrics:
    """Realized performance of a cohort. All counts are over CLOSED
    trades; gross_realized_pnl_usd is the SUM of realized_pnl_usd.

    Bucket semantics:
      win    : realized_pnl_usd > 0
      loss   : realized_pnl_usd < 0
      scratch: realized_pnl_usd == 0  (counted in n_total only)

    n_wins + n_losses MAY be less than n_total when scratches exist.
    win_rate = n_wins / n_total when n_total > 0, else 0.0. Scratches
    dilute the rate — the conservative interpretation, since failure to
    capture edge still incurs opportunity cost.
    """
    n_total: int
    n_wins: int
    n_losses: int
    win_rate: float
    gross_realized_pnl_usd: Decimal


# Module-level sentinel returned when a requested cohort isn't in the
# cache. Singleton so the hot path doesn't allocate per call.
_EMPTY_METRICS = CohortMetrics(
    n_total=0,
    n_wins=0,
    n_losses=0,
    win_rate=0.0,
    gross_realized_pnl_usd=Decimal("0"),
)


# ──────────────────────────────────────────────────────────────────────────
# OutcomeTracker
# ──────────────────────────────────────────────────────────────────────────
class OutcomeTracker:
    """Periodically polls the trades table, computes per-cohort metrics,
    caches them in memory for fast hot-path lookup."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        poll_interval_seconds: float = 300.0,    # 5 minutes
        logger: logging.Logger | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._poll_interval_seconds = poll_interval_seconds
        self._log = logger or logging.getLogger(__name__)
        # Atomic-swap cache: writes replace the dict reference whole.
        # Readers see either the old or the new cache, never an
        # in-between state. CPython dict assignment is one bytecode op.
        self._cache: dict[CohortKey, CohortMetrics] = {}
        self._stop_event = asyncio.Event()
        self._last_refresh_at: datetime | None = None

    # ── Lifecycle ────────────────────────────────────────────────────────
    def request_stop(self) -> None:
        """Signal run_poll_loop to exit at the next boundary."""
        self._stop_event.set()

    async def run_poll_loop(self) -> None:
        """Long-running task. Refresh the cache, then wait up to
        `poll_interval_seconds` for either the next tick or a stop signal.

        Exception policy:
          - asyncio.CancelledError propagates (graceful shutdown).
          - All other exceptions log at WARNING and the loop continues.
            The cache retains its last good values — stale beats empty.
        """
        while not self._stop_event.is_set():
            try:
                await self.refresh_now()
            except asyncio.CancelledError:
                raise
            except Exception:
                # WARNING per logging-level discipline — handled retry,
                # not pipeline-halting state corruption.
                self._log.warning(
                    "outcome_tracker_refresh_failed", exc_info=True,
                )

            # Wait for either the next tick OR the stop signal —
            # whichever comes first. wait_for raises TimeoutError on
            # the timer; that's the normal "next tick" path.
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=self._poll_interval_seconds,
                )
                # Stop event set; exit cleanly.
                return
            except asyncio.TimeoutError:
                continue

    async def refresh_now(self) -> None:
        """Trigger one DB refresh; replace the cache atomically. Public
        so tests and operator hooks can force a refresh outside the
        normal cadence."""
        new_cache = await self._compute_metrics_from_db()
        # Atomic reference swap. Readers calling get_metrics() see
        # either the old cache or the new — never a partial state.
        self._cache = new_cache
        self._last_refresh_at = datetime.now(tz=timezone.utc)
        self._log.info(
            "outcome_tracker_refreshed cohorts=%d closed_trades=%d",
            len(new_cache),
            sum(m.n_total for m in new_cache.values()),
        )

    # ── Hot-path read ────────────────────────────────────────────────────
    def get_metrics(self, key: CohortKey) -> CohortMetrics:
        """Synchronous, lock-free cache lookup. Returns _EMPTY_METRICS
        for unknown cohorts (NEVER raises KeyError) so cascade callers
        apply uniform decision logic without special-casing missing data.
        dict.get is atomic in CPython; no lock required."""
        return self._cache.get(key, _EMPTY_METRICS)

    @property
    def last_refresh_at(self) -> datetime | None:
        """UTC timestamp of the last successful refresh, or None if no
        refresh has succeeded yet. Surfaced so /health-style endpoints
        and dashboards can flag staleness."""
        return self._last_refresh_at

    # ── DB aggregation ──────────────────────────────────────────────────
    async def _compute_metrics_from_db(
        self,
    ) -> dict[CohortKey, CohortMetrics]:
        """Roll up CLOSED trades into per-cohort metrics.

        SQLAlchemy 2.0 syntax: select(...).where(...).group_by(...).
        Win / loss buckets via CASE — portable across SQLite (dev) and
        Postgres (prod) without dialect-specific tricks.

        Trades with strategy_tag IS NULL are excluded — they're legacy
        rows that predate strategy attribution and would muddle cohort
        analysis if rolled up under a sentinel key."""
        win_case = case((Trade.realized_pnl_usd > 0, 1), else_=0)
        loss_case = case((Trade.realized_pnl_usd < 0, 1), else_=0)

        stmt = (
            select(
                Trade.strategy_tag,
                Trade.security_type,
                Trade.side,
                func.count().label("n_total"),
                func.sum(win_case).label("n_wins"),
                func.sum(loss_case).label("n_losses"),
                func.coalesce(
                    func.sum(Trade.realized_pnl_usd), 0
                ).label("gross_pnl"),
            )
            .where(
                Trade.status == TradeStatus.CLOSED,
                Trade.strategy_tag.is_not(None),
            )
            .group_by(
                Trade.strategy_tag,
                Trade.security_type,
                Trade.side,
            )
        )

        async with self._session_factory() as session:
            result = await session.execute(stmt)
            rows = result.all()

        out: dict[CohortKey, CohortMetrics] = {}
        for row in rows:
            n_total = int(row.n_total or 0)
            n_wins = int(row.n_wins or 0)
            n_losses = int(row.n_losses or 0)
            win_rate = (n_wins / n_total) if n_total > 0 else 0.0
            gross_pnl = Decimal(str(row.gross_pnl or 0))
            # SQLAlchemy returns the enum member for SAEnum-typed columns;
            # coerce to plain string so CohortKey stays string-typed and
            # comparable with raw 'equity'/'long' literals at call sites.
            sec_type = (
                row.security_type.value
                if isinstance(row.security_type, SecurityType)
                else str(row.security_type)
            )
            side = (
                row.side.value
                if isinstance(row.side, Side)
                else str(row.side)
            )
            key = CohortKey(
                strategy_tag=str(row.strategy_tag),
                security_type=sec_type,
                side=side,
            )
            out[key] = CohortMetrics(
                n_total=n_total,
                n_wins=n_wins,
                n_losses=n_losses,
                win_rate=win_rate,
                gross_realized_pnl_usd=gross_pnl,
            )
        return out
