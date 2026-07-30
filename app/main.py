"""
Application root — assembles all services into a running FastAPI app.

Initialization order (Section 10.3 of the E*TRADE build briefing)
-----------------------------------------------------------------
  1. Settings
  2. Async DB engine + sessionmaker (mkdir parent for SQLite path)
  3. OutcomeTracker (DB-only; no broker dep)
  4. EtradeClient (entered as async context manager)
  5. EtradeMarketDataService (depends on broker)
  6. DrawdownManager
  7. PDTComplianceChecker
  8. BaselineMomentumStrategy + StrategyAggregator
  9. AutoTrader (consumes settings, broker, session_factory, aggregator,
     pdt_checker — drawdown is wired EXTERNALLY, see below)
 10. Four background tasks:
       - AutoTrader.run_entry_loop  (60 s cadence — pre-trade cascade)
       - AutoTrader.run_exit_loop   ( 5 s cadence — time-stop driver)
       - OutcomeTracker.run_poll_loop
       - drawdown_monitor_loop (in-module)
       - asyncio_loop_watchdog (in-module — silent-stall detector)
       - bankroll_sweep_loop (in-module — daily equity snapshots)
     Plus synthetic_fill_loop in sandbox mode.

Drawdown wiring (Prompt 10)
---------------------------
Rather than passing drawdown_manager into AutoTrader, this lifespan
owns a `drawdown_monitor_loop` task that polls broker.get_balance()
every 60 s, feeds the result to drawdown.update_peak_equity(), and
calls AutoTrader.request_stop() on a killswitch latch. Keeps AutoTrader
drawdown-agnostic; centralizes the wiring at the application root —
swappable for a different drawdown source (broker websocket, custom
NAV computation) without touching AutoTrader code.

Shutdown
--------
On lifespan exit, AsyncExitStack pops cleanups in LIFO order:
  1. _shutdown_named_tasks  → request_stop + asyncio.wait(timeout=30s)
                              + cancel any laggards. Covers BOTH
                              AutoTrader loops (entry + exit) AND
                              OutcomeTracker via the shared stop_event.
  2. _shutdown_drawdown_monitor → cancel directly (no request_stop API)
                                  and await its CancelledError.
  3. broker.__aexit__       → close httpx pool.
  4. engine.dispose         → release DB connections.

Deployment constraint
---------------------
This app MUST run with workers=1. Trading-loop state, drawdown peak,
killswitch latch, OutcomeTracker cache, and MarketData cache are all
in-process; multiple workers would race and produce duplicated trades.
"""
from __future__ import annotations

import asyncio
import logging
import time
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, AsyncIterator

from fastapi import FastAPI, Request
from fastapi.staticfiles import StaticFiles
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.web.routes import router as web_router

# Windows event-loop note
# -----------------------
# psycopg 3 async requires SelectorEventLoop on Windows; the platform
# default ProactorEventLoop raises InterfaceError. This is enforced at
# the *launcher* level (run.py uses asyncio.run(..., loop_factory=...))
# rather than here, because uvicorn 0.39 hardcodes ProactorEventLoop in
# its asyncio_loop_factory and ignores any policy set from the app side.

from app.core.config import Settings, get_settings
from app.models.bankroll import BankrollSnapshot
from app.services.auto_trader import AutoTrader
from app.services.drawdown_manager import DrawdownManager
from app.services.etrade_client import EtradeClient
from app.services.market_data import (
    EtradeMarketDataService,
    YahooMarketDataService,
)
from app.services.outcome_tracker import OutcomeTracker
from app.services.paper_broker import PaperBroker
from app.services.pdt_compliance import PDTComplianceChecker
from app.services.synthetic_fill import synthetic_fill_loop
from app.strategies.base import StrategyAggregator
from app.strategies.baseline_momentum import BaselineMomentumStrategy
from app.strategies.bracket_exit import BracketExitStrategy
from app.strategies.exit_base import ExitAggregator
from app.strategies.predictive_ml import PredictiveMLStrategy


_LOG = logging.getLogger(__name__)
_NAMED_TASKS_SHUTDOWN_TIMEOUT_SECONDS = 30.0
_DRAWDOWN_MONITOR_INTERVAL_SECONDS = 60.0
_LOOP_WATCHDOG_INTERVAL_SECONDS = 1.0
_LOOP_WATCHDOG_LAG_THRESHOLD_SECONDS = 0.5
_BANKROLL_SWEEP_INTERVAL_SECONDS = 24 * 60 * 60   # 86_400 — once per day
_BASELINE_MOMENTUM_SYMBOLS = ["SPY", "QQQ", "IWM"]


# ──────────────────────────────────────────────────────────────────────────
# Phase-1 ML model stub
# ──────────────────────────────────────────────────────────────────────────
class _StubMLModel:
    """Phase-1 placeholder model. `predict(features)` always returns
    0.0 so PredictiveMLStrategy is wired into the cascade but never
    actually triggers a trade. Safe default — operator replaces this
    with a real loaded sklearn/xgboost/PyTorch model (or passes
    `model_path=<pickle path>` to PredictiveMLStrategy) to activate
    predictions. The strategy is wired regardless so its decision_inputs
    plumbing can be exercised end-to-end without an actual model."""

    def predict(self, features):
        # features is shape (n, n_features); return a probability per row.
        return [0.0 for _ in features]


def _ensure_sqlite_data_directory(database_url: str) -> None:
    """If DATABASE_URL points to a SQLite file (sqlite[+driver]:///path),
    create the parent directory so the engine can open the file. No-op
    for in-memory SQLite (`:memory:`) or non-SQLite URLs."""
    if "sqlite" not in database_url.lower():
        return
    parts = database_url.split(":///", 1)
    if len(parts) != 2:
        return
    db_path = parts[1]
    if not db_path or db_path == ":memory:":
        return
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)


# ──────────────────────────────────────────────────────────────────────────
# drawdown_monitor_loop — the wrapper hook (Prompt 10)
# ──────────────────────────────────────────────────────────────────────────
async def drawdown_monitor_loop(
    *,
    broker: EtradeClient,
    drawdown: DrawdownManager,
    autotrader: AutoTrader,
    poll_interval_seconds: float = _DRAWDOWN_MONITOR_INTERVAL_SECONDS,
    logger: logging.Logger | None = None,
) -> None:
    """Background task: poll broker.get_balance() every
    poll_interval_seconds, feed equity to drawdown.update_peak_equity(),
    request AutoTrader.stop() on killswitch latch.

    Lives in main.py rather than inside AutoTrader so the AutoTrader
    stays drawdown-agnostic (Prompt 10's wrapper-hook directive) and
    the monitor can be swapped for a different drawdown source without
    touching the cascade.

    Failure policy
    --------------
      - Any exception during a poll cycle is logged at WARNING and the
        loop continues. Stale equity beats a dead monitor.
      - asyncio.CancelledError propagates for graceful shutdown.
      - The AutoTrader stop signal fires EXACTLY ONCE per latch
        (idempotent against multiple polls observing the same latched
        state); we keep polling afterward for telemetry but never
        re-signal.
    """
    log = logger or logging.getLogger("drawdown_monitor")
    killswitch_already_signaled = False
    while True:
        try:
            balance = await broker.get_balance()
            await drawdown.update_peak_equity(
                float(balance.account_value_usd)
            )
            if (
                drawdown.killswitch_engaged
                and not killswitch_already_signaled
            ):
                # ERROR per logging-level discipline — pipeline-halting
                # state corruption (the killswitch IS the halt).
                log.error(
                    "drawdown_monitor_killswitch_tripped — "
                    "requesting AutoTrader stop"
                )
                autotrader.request_stop()
                killswitch_already_signaled = True
        except asyncio.CancelledError:
            raise
        except Exception:
            log.warning(
                "drawdown_monitor_poll_failed", exc_info=True,
            )

        await asyncio.sleep(poll_interval_seconds)


# ──────────────────────────────────────────────────────────────────────────
# asyncio_loop_watchdog — silent-stall detector (post-2026-05-21 audit)
# ──────────────────────────────────────────────────────────────────────────
async def asyncio_loop_watchdog(
    *,
    interval_seconds: float = _LOOP_WATCHDOG_INTERVAL_SECONDS,
    lag_threshold_seconds: float = _LOOP_WATCHDOG_LAG_THRESHOLD_SECONDS,
    logger: logging.Logger | None = None,
) -> None:
    """Detect silent event-loop starvation by comparing requested vs
    actual asyncio.sleep durations.

    Forensic motivation
    -------------------
    The 2026-05-21 audit found a 12-minute window during which the
    exit pass ran zero iterations because a single broker / market-
    data await on the entry side blocked the event loop. The
    architecture refactor (separate entry / exit tasks) cuts the
    BLAST RADIUS of such a stall; this watchdog cuts the DETECTION
    LATENCY. We want to know BEFORE the next forensic audit, not after.

    Technique
    ---------
    Every `interval_seconds`:

        t0  = time.monotonic()
        await asyncio.sleep(interval_seconds)
        lag = (time.monotonic() - t0) - interval_seconds

    `lag` is the time the loop spent NOT scheduling this task beyond
    the requested sleep. On a healthy loop it is bounded by OS timer
    resolution (~15.6 ms on Windows). Any value above
    `lag_threshold_seconds` (default 500 ms) means another coroutine
    held the loop for that long — exactly the failure mode the audit
    caught.

    Footprint
    ---------
    One sleep + two time.monotonic() calls + one compare per tick.
    asyncio.all_tasks() is only invoked when a slip fires (rare and
    forensically valuable). At 1 Hz the watchdog cannot meaningfully
    contribute to the starvation it measures.

    Failure policy
    --------------
      - asyncio.CancelledError propagates for graceful shutdown.
      - Any other exception logs at WARNING (with exc_info) and the
        loop continues after a rate-limit sleep; a dead watchdog is
        worse than a noisy one.
    """
    log = logger or logging.getLogger("loop_watchdog")
    cumulative_slip_count = 0
    while True:
        try:
            t0 = time.monotonic()
            await asyncio.sleep(interval_seconds)
            lag = (time.monotonic() - t0) - interval_seconds
            if lag >= lag_threshold_seconds:
                cumulative_slip_count += 1
                tasks = asyncio.all_tasks()
                # Sort by name for determinism; truncate concatenation
                # so a runaway fan-out cannot emit a 50 KB log line.
                names = ",".join(sorted(t.get_name() for t in tasks))
                if len(names) > 200:
                    names = names[:200] + "...(truncated)"
                log.warning(
                    "asyncio_loop_slip lag_seconds=%.4f "
                    "threshold_seconds=%.3f cumulative_slips=%d "
                    "tasks_running=%d active_tasks=%s",
                    lag, lag_threshold_seconds, cumulative_slip_count,
                    len(tasks), names,
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            log.warning(
                "asyncio_loop_watchdog_iteration_failed", exc_info=True,
            )
            # Rate-limit retries — a persistent internal bug should
            # not tight-loop and bury the logs.
            await asyncio.sleep(interval_seconds)


# ──────────────────────────────────────────────────────────────────────────
# bankroll_sweep_loop — daily equity-snapshot writer
# ──────────────────────────────────────────────────────────────────────────
async def _write_bankroll_snapshot(
    broker: EtradeClient,
    session_factory: async_sessionmaker[AsyncSession],
    log: logging.Logger,
) -> None:
    """Take a single bankroll snapshot and persist it.

    Two broker calls per snapshot (get_balance + get_positions) so we
    record an AUTHORITATIVE open-positions value rather than deriving
    one from NAV − cash. The derived form silently assumes
    NAV = cash + positions, which breaks on shorts (market_value can
    be negative) and on sandbox stubs that don't model positions.
    """
    now_utc = datetime.now(tz=timezone.utc)
    balance = await broker.get_balance()
    positions = await broker.get_positions()
    open_positions_value = sum(
        (p.market_value_usd for p in positions),
        start=Decimal("0"),
    )
    snapshot = BankrollSnapshot(
        snapshot_time=now_utc,
        total_equity_usd=balance.account_value_usd,
        # settled_cash_usd ← cash_buying_power_usd, NOT cash_usd. The
        # Balance DTO marks cash_buying_power_usd as "tradeable on cash
        # account rules (settled funds only)" — i.e., the cleared
        # portion. cash_usd is the raw total and may include unsettled
        # funds. The forensic point of this table is to detect/exclude
        # ghost (unsettled) funds, so picking the wrong field here
        # would defeat the purpose.
        settled_cash_usd=balance.cash_buying_power_usd,
        open_positions_value_usd=open_positions_value,
    )
    async with session_factory() as session:
        session.add(snapshot)
        await session.commit()
    log.info(
        "bankroll_snapshot_written total_equity_usd=%s "
        "settled_cash_usd=%s open_positions_value_usd=%s",
        balance.account_value_usd, balance.cash_buying_power_usd,
        open_positions_value,
    )


async def bankroll_sweep_loop(
    *,
    broker: EtradeClient,
    session_factory: async_sessionmaker[AsyncSession],
    interval_seconds: float = _BANKROLL_SWEEP_INTERVAL_SECONDS,
    logger: logging.Logger | None = None,
) -> None:
    """Periodic equity-snapshot writer for the compounding curve.

    Cadence
    -------
    Snapshot-at-boot, then sleep `interval_seconds`, repeat. The
    boot-first pattern means every restart yields a fresh baseline
    within seconds (a few extra rows on restart-heavy days are an
    acceptable cost for "always have a recent snapshot"). Default
    interval is 24 hours — operator can shorten via the constructor
    for sandbox/replay testing.

    Failure policy
    --------------
      - asyncio.CancelledError propagates for graceful shutdown.
      - Any other exception (broker timeout, DB outage, malformed
        Balance) is logged at WARNING with traceback and the loop
        continues. A skipped snapshot is preferable to a dead loop:
        the next cycle tries again, and the gap is itself a forensic
        signal ("we lost this day's snapshot — why?").
    """
    log = logger or logging.getLogger("bankroll_sweep")
    while True:
        try:
            await _write_bankroll_snapshot(broker, session_factory, log)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.warning("bankroll_sweep_failed", exc_info=True)
        # Sleep AFTER attempting the snapshot so a failed write does
        # not eat its slot — it logs and the next sleep boundary
        # naturally retries.
        await asyncio.sleep(interval_seconds)


# ──────────────────────────────────────────────────────────────────────────
# Shutdown helpers (registered as AsyncExitStack callbacks)
# ──────────────────────────────────────────────────────────────────────────
async def _shutdown_named_tasks(
    autotrader: AutoTrader,
    outcome_tracker: OutcomeTracker,
    entry_task: asyncio.Task[None],
    exit_task: asyncio.Task[None],
    outcome_task: asyncio.Task[None],
) -> None:
    """Signal stop on AutoTrader (shared stop_event drains BOTH the
    entry and exit loops) and OutcomeTracker, then asyncio.wait up to
    30 s for all three tasks to drain. Cancel any laggards.

    Aligned with Kubernetes default `terminationGracePeriodSeconds=30`:
    a task that hasn't drained in 30 s is hanging on an I/O lock and
    needs to be killed."""
    _LOG.info("named_tasks_shutdown_initiated")
    # One request_stop() call sets the shared Event watched by both
    # run_entry_loop and run_exit_loop — see AutoTrader.request_stop.
    autotrader.request_stop()
    outcome_tracker.request_stop()

    done, pending = await asyncio.wait(
        {entry_task, exit_task, outcome_task},
        timeout=_NAMED_TASKS_SHUTDOWN_TIMEOUT_SECONDS,
    )
    for task in pending:
        _LOG.warning(
            "named_task_shutdown_timeout cancelling task=%s",
            task.get_name(),
        )
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
    _LOG.info(
        "named_tasks_shutdown_complete drained=%d cancelled=%d",
        len(done), len(pending),
    )


async def _shutdown_drawdown_monitor(
    drawdown_task: asyncio.Task[None],
) -> None:
    """drawdown_monitor_loop has no request_stop API — it's a free
    function in main.py, not a service class. Cancel directly and
    swallow the resulting CancelledError."""
    _LOG.info("drawdown_monitor_shutdown_initiated")
    drawdown_task.cancel()
    try:
        await drawdown_task
    except asyncio.CancelledError:
        pass
    _LOG.info("drawdown_monitor_shutdown_complete")


# ──────────────────────────────────────────────────────────────────────────
# Lifespan — strict initialization order; reverse-order teardown
# ──────────────────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    async with AsyncExitStack() as stack:
        # ── Step 1: settings ────────────────────────────────────────────
        settings: Settings = get_settings()
        db_scheme = settings.DATABASE_URL.split("://", 1)[0]
        _LOG.info(
            "lifespan_startup sandbox=%s live_trading=%s db_scheme=%s "
            "max_drawdown_pct=%.4f max_margin_util_pct=%.4f",
            settings.IS_SANDBOX_MODE,
            settings.LIVE_TRADING_ENABLED,
            db_scheme,
            settings.MAX_DRAWDOWN_PCT,
            settings.MAX_MARGIN_UTILIZATION_PCT,
        )

        # ── Step 2: async DB engine + sessionmaker ─────────────────────
        # Create the SQLite parent directory if needed BEFORE the engine
        # tries to open the file. No-op for non-SQLite URLs.
        _ensure_sqlite_data_directory(settings.DATABASE_URL)
        engine = create_async_engine(settings.DATABASE_URL)
        stack.push_async_callback(engine.dispose)
        session_factory = async_sessionmaker(engine, expire_on_commit=False)

        # ── Step 3: OutcomeTracker (DB-only, no broker dep) ────────────
        outcome_tracker = OutcomeTracker(session_factory=session_factory)

        # ── Step 4: broker client ──────────────────────────────────────
        # Broker selection: USE_PAPER_BROKER routes ALL broker calls
        # through PaperBroker (live Yahoo quotes, internal cash +
        # positions ledger) instead of EtradeClient. Both implement
        # BrokerInterface, so the cascade, exit loop, bankroll sweep,
        # and market_data layer all work unchanged.
        #
        # The choice is logged at boot so any post-mortem can answer
        # "was this trade run against the live broker, the sandbox,
        # or the paper broker?" deterministically. The AsyncExitStack
        # ensures the chosen broker's __aexit__ (which closes the
        # underlying httpx.AsyncClient in either case) runs on
        # shutdown.
        if settings.USE_PAPER_BROKER:
            _LOG.info(
                "lifespan_broker_selected impl=paper_broker "
                "stub_balance_usd=%s",
                settings.SANDBOX_STUB_BALANCE_USD,
            )
            broker = await stack.enter_async_context(
                PaperBroker(settings=settings)
            )
        else:
            _LOG.info("lifespan_broker_selected impl=etrade_client")
            broker = await stack.enter_async_context(
                EtradeClient(settings=settings)
            )

        # ── Step 5: market data service ────────────────────────────────
        # In paper-broker mode we route market-data through
        # YahooMarketDataService — it implements get_bars (Yahoo's
        # OHLCV endpoint) which EtradeMarketDataService does NOT
        # (the Etrade variant's get_bars raises a not-implemented
        # stub). Without this switch, PredictiveMLStrategy would
        # drop every candidate to processing_error on get_bars
        # failure. Live-broker mode keeps EtradeMarketDataService
        # (and get_bars will raise until E*TRADE's historical
        # endpoint is wired).
        market_data: Any
        if settings.USE_PAPER_BROKER:
            _LOG.info("lifespan_market_data_selected impl=yahoo")
            market_data = await stack.enter_async_context(
                YahooMarketDataService()
            )
        else:
            _LOG.info("lifespan_market_data_selected impl=etrade")
            market_data = EtradeMarketDataService(broker=broker)

        # ── Step 6: drawdown manager ───────────────────────────────────
        # start() begins the init grace clock; killswitch checks are
        # skipped for `init_grace_seconds` after this call.
        drawdown = DrawdownManager(
            settings=settings,
            session_factory=session_factory,
        )
        drawdown.start()

        # ── Step 7: PDT compliance checker ─────────────────────────────
        pdt_checker = PDTComplianceChecker(session_factory=session_factory)

        # ── Step 8: strategies + aggregators ───────────────────────────
        baseline_momentum = BaselineMomentumStrategy(
            market_data=market_data,
            target_symbols=_BASELINE_MOMENTUM_SYMBOLS,
            # Risk-based sizing: bankroll × risk_pct ÷ stop_distance,
            # capped at max_notional. See config.BANKROLL_RISK_PER_TRADE_PCT
            # and config.MAX_NOTIONAL_PER_TRADE_USD for forensic details.
            risk_per_trade_pct=settings.BANKROLL_RISK_PER_TRADE_PCT,
            max_notional_per_trade_usd=settings.MAX_NOTIONAL_PER_TRADE_USD,
            stop_loss_bps=settings.EXIT_STOP_LOSS_BPS,
        )
        # PredictiveMLStrategy — wired with a stub model that never
        # triggers (returns 0.0 for every prediction). Replace
        # `_StubMLModel()` with a real loaded model (or pass
        # `model_path=Path(...)` for pickle-on-disk) to activate.
        # See predictive_ml.py module docstring for the architecture
        # and the sklearn-wrapping adapter pattern.
        predictive_ml = PredictiveMLStrategy(
            market_data=market_data,
            target_symbols=_BASELINE_MOMENTUM_SYMBOLS,
            risk_per_trade_pct=settings.BANKROLL_RISK_PER_TRADE_PCT,
            max_notional_per_trade_usd=settings.MAX_NOTIONAL_PER_TRADE_USD,
            stop_loss_bps=settings.EXIT_STOP_LOSS_BPS,
            model=_StubMLModel(),
            model_version="phase1-stub-v0",
            probability_threshold=0.65,
            timeframe="5m",
            lookback=30,
        )
        aggregator = StrategyAggregator(
            strategies=[baseline_momentum, predictive_ml],
        )

        # Exit strategy: bracket (stop loss / take profit / time stop).
        # Threshold values come from Settings so the resolved exit
        # configuration is in the audit-readable boot log.
        bracket_exit = BracketExitStrategy(
            market_data=market_data,
            stop_loss_bps=settings.EXIT_STOP_LOSS_BPS,
            take_profit_bps=settings.EXIT_TAKE_PROFIT_BPS,
            time_stop_seconds=settings.EXIT_TIME_STOP_SECONDS,
        )
        exit_aggregator = ExitAggregator(strategies=[bracket_exit])

        # ── Step 9: AutoTrader ─────────────────────────────────────────
        # NOTE: drawdown_manager is NOT injected here per Prompt 10's
        # wrapper-hook directive. The drawdown_monitor_loop below polls
        # equity externally and signals AutoTrader.request_stop() on a
        # killswitch latch. pdt_checker IS injected — kept from Prompt 5.
        autotrader = AutoTrader(
            settings=settings,
            broker=broker,
            session_factory=session_factory,
            candidate_source=aggregator,
            exit_source=exit_aggregator,
            pdt_checker=pdt_checker,
        )

        # ── Step 10: launch background tasks ───────────────────────────
        # Entry and exit run as INDEPENDENT tasks so a slow broker / market-
        # data await on the entry side cannot starve the exit pass. The
        # 2026-05-21 audit showed a 12-minute exit blackout caused by
        # exactly this coupling; do not collapse them back into one loop.
        entry_task = asyncio.create_task(
            autotrader.run_entry_loop(), name="autotrader_entry_loop",
        )
        exit_task = asyncio.create_task(
            autotrader.run_exit_loop(), name="autotrader_exit_loop",
        )
        outcome_task = asyncio.create_task(
            outcome_tracker.run_poll_loop(),
            name="outcome_tracker_poll_loop",
        )
        drawdown_task = asyncio.create_task(
            drawdown_monitor_loop(
                broker=broker,
                drawdown=drawdown,
                autotrader=autotrader,
            ),
            name="drawdown_monitor_loop",
        )
        # Silent-stall detector. Independent of any service — measures
        # loop scheduling lag directly via monotonic clock. See the
        # asyncio_loop_watchdog docstring for the forensic justification.
        watchdog_task = asyncio.create_task(
            asyncio_loop_watchdog(),
            name="asyncio_loop_watchdog",
        )
        # Daily equity-snapshot writer for compounding analytics and
        # ghost-fund detection. See bankroll_sweep_loop docstring for
        # the forensic justification.
        bankroll_sweep_task = asyncio.create_task(
            bankroll_sweep_loop(
                broker=broker, session_factory=session_factory,
            ),
            name="bankroll_sweep_loop",
        )
        tasks: list[asyncio.Task[None]] = [
            entry_task, exit_task, outcome_task, drawdown_task,
            watchdog_task, bankroll_sweep_task,
        ]

        # Synthetic-fill loop (sandbox-only). Created only when the
        # sandbox stub is active — workaround for E*TRADE sandbox not
        # implementing order endpoints. The two guards together make
        # this task unreachable in production:
        #   IS_SANDBOX_MODE=true  AND  SANDBOX_STUB_BALANCE_USD is set.
        synthetic_fill_task: asyncio.Task[None] | None = None
        if (
            settings.IS_SANDBOX_MODE
            and settings.SANDBOX_STUB_BALANCE_USD is not None
        ):
            synthetic_fill_task = asyncio.create_task(
                synthetic_fill_loop(session_factory=session_factory),
                name="synthetic_fill_loop",
            )
            tasks.append(synthetic_fill_task)
            stack.push_async_callback(
                _shutdown_drawdown_monitor, synthetic_fill_task,
            )

        # Cleanup callbacks — AsyncExitStack pops in LIFO order, so the
        # named-tasks shutdown runs FIRST on exit, then bankroll_sweep,
        # then the watchdog, then drawdown, then broker close (Step 4),
        # then engine dispose (Step 2). (synthetic_fill cleanup, if
        # active, was pushed just above and pops between drawdown and
        # the named-tasks shutdown.)
        stack.push_async_callback(
            _shutdown_drawdown_monitor, drawdown_task,
        )
        # Reusing _shutdown_drawdown_monitor — despite the name, it is
        # a generic cancel+await+swallow-CancelledError helper.
        stack.push_async_callback(
            _shutdown_drawdown_monitor, watchdog_task,
        )
        # Same generic-helper reuse for bankroll_sweep. Pushed AFTER
        # watchdog so it pops BEFORE — order doesn't matter for
        # correctness (no inter-task dependencies in shutdown), keeps
        # the LIFO order intuitive: "newest task cleaned up first".
        stack.push_async_callback(
            _shutdown_drawdown_monitor, bankroll_sweep_task,
        )
        stack.push_async_callback(
            _shutdown_named_tasks,
            autotrader, outcome_tracker, entry_task, exit_task, outcome_task,
        )

        # ── Stash on app.state for endpoints + future debug surfaces ──
        app.state.settings = settings
        app.state.engine = engine
        app.state.session_factory = session_factory
        app.state.broker = broker
        app.state.market_data = market_data
        app.state.drawdown = drawdown
        app.state.pdt_checker = pdt_checker
        app.state.outcome_tracker = outcome_tracker
        app.state.aggregator = aggregator
        app.state.exit_aggregator = exit_aggregator
        app.state.autotrader = autotrader
        app.state.watchdog_task = watchdog_task
        app.state.bankroll_sweep_task = bankroll_sweep_task
        app.state.tasks = tasks

        _LOG.info("lifespan_startup_complete")
        yield


# ──────────────────────────────────────────────────────────────────────────
# FastAPI app + endpoints
# ──────────────────────────────────────────────────────────────────────────
app = FastAPI(title="ETrader AutoTrader", lifespan=lifespan)

# Read-only monitoring UI. Mounts /static for CSS + bundled HTMX, and
# attaches the web router (/, /partials/dashboard). Templates live in
# app/templates/. The UI never writes to the audit spine.
_STATIC_DIR = Path(__file__).resolve().parent / "static"
app.mount("/static", StaticFiles(directory=str(_STATIC_DIR)), name="static")
app.include_router(web_router)


@app.get("/health")
async def health(request: Request) -> dict[str, Any]:
    """Liveness + killswitch status. `killswitch_tripped=true` returns
    200 deliberately — the loop is still alive (or AutoTrader has
    cleanly stopped); restarting the pod would just clear the latch
    and start the bleed over."""
    drawdown: DrawdownManager = request.app.state.drawdown
    return {
        "status": "ok",
        "killswitch_tripped": drawdown.killswitch_engaged,
    }
