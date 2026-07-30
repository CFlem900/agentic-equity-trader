"""
AutoTrader — entry cascade + independent exit loop.

Cycle structure
---------------
On each cycle:
  1. Fetch a list of TradeCandidate objects from a CandidateSource.
  2. Snapshot account balance and current positions from the broker.
  3. Run each candidate through the pre-trade cascade. Two rejection
     classes (Section 5.5 / Prompt 3 review):
       - DATA-QUALITY drops (bad_quote, bad_spread, stale_quote,
         processing_error) — broken inputs, NOT counterfactuals.
         Counter only; no DB row.
       - RISK / STATE rejections (pdt_rule, buying_power, margin_cap,
         already_in_position, live_trading_disabled) — true
         counterfactuals. Counter + shadow_blocked row with
         strategy_tag + decision_inputs preserved.
  4. For survivors:
       - LIVE_TRADING_ENABLED=True  → broker.place_order(...) and
         persist a SUBMITTED row (or REJECTED if synchronously refused).
       - LIVE_TRADING_ENABLED=False → _log_shadow_trade() records a
         shadow_blocked row with reason='live_trading_disabled'.
  5. Emit exactly one INFO summary line, drops sorted by count DESC:
       CASCADE cycle #N | in=X passed=Y | drops: name=count, ...

Exit loop decoupling (post-2026-05-21 forensic audit)
-----------------------------------------------------
Entry and exit work run on independent asyncio tasks with independent
cadences. Forensic justification: a 60-s decision cadence cannot enforce
a 60-s time-stop (Nyquist floor → >=2x cadence holds), and any blocking
await inside the entry cycle (broker stall, market-data lag) used to
starve the exit pass too — observed as a 12-minute exit blackout on
2026-05-21 that drained 33 positions in a single batch. Splitting the
loops means:
  - run_entry_loop ticks every cycle_interval_seconds (default 60).
  - run_exit_loop  ticks every exit_interval_seconds  (default  5).
  - request_stop() sets a single shared Event; both loops drain.

Resilience
----------
The outer loop wraps each cycle in a broad try/except. On failure it
logs at WARNING (per logging-level discipline — ERROR is for state
corruption, not handled retries), sleeps for `recovery_sleep_seconds`,
and continues. asyncio.CancelledError is allowed to propagate so
graceful shutdown still works.

Per-candidate exceptions are isolated: a single failure cannot abort
the cycle. They log at WARNING and count as `processing_error` drops
(data-quality class — no shadow row written).
"""
from __future__ import annotations

import asyncio
import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Protocol, runtime_checkable

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.models.trades import SecurityType, Side, Trade, TradeStatus
from app.services.broker_protocol import (
    Balance,
    BrokerInterface,
    OrderRequest,
    Position,
    Quote,
)
from app.services.pdt_compliance import PDTComplianceChecker


# ──────────────────────────────────────────────────────────────────────────
# Cascade DTOs
# ──────────────────────────────────────────────────────────────────────────
@dataclass(frozen=True)
class TradeCandidate:
    """A single candidate trade, passed through the cascade.

    `quote` is the exact quote snapshot the strategy used to generate the
    candidate — captured BEFORE the cascade runs so the recorded
    counterfactual reflects the decision-time inputs, not whatever the
    market looks like when the row is finally written.

    `strategy_tag` is mandatory: it ties every shadow / live row back to
    the signal source so per-strategy attribution can be computed from
    the audit log alone.

    `decision_inputs` is the strategy's signal vector (z_score,
    volume_surge_pct, atr_multiple, ...) — heterogeneous across
    strategies, so it lands in the JSON column verbatim. Section 5.5:
    every input to every decision must be persisted.
    """

    symbol: str
    security_type: str            # 'equity' | 'option'
    side: str                     # 'long' | 'short' (POSITION side)
    action: str                   # 'open' | 'close'
    quantity: Decimal
    limit_price_usd: Decimal | None
    quote: Quote
    strategy_tag: str
    decision_inputs: dict[str, Any] = field(default_factory=dict)


@dataclass
class CycleStats:
    """Per-cycle cascade counters — the source for the summary log line.
    Drops are sorted by count DESC (biggest bleed first) with
    alphabetical tiebreak for deterministic test snapshots."""

    cycle_number: int
    candidates_in: int = 0
    passed: int = 0
    drops: dict[str, int] = field(default_factory=dict)

    def drop(self, reason: str) -> None:
        self.drops[reason] = self.drops.get(reason, 0) + 1

    def pass_(self) -> None:
        self.passed += 1

    def format_summary(self) -> str:
        if self.drops:
            # DESC by count; alphabetical tiebreak. The 3am-on-call view
            # of "what's killing us most" goes at the front of the line.
            sorted_drops = sorted(
                self.drops.items(), key=lambda kv: (-kv[1], kv[0])
            )
            drops_str = ", ".join(
                f"{name}={count}" for name, count in sorted_drops
            )
        else:
            drops_str = "none"
        return (
            f"CASCADE cycle #{self.cycle_number} | "
            f"in={self.candidates_in} passed={self.passed} | "
            f"drops: {drops_str}"
        )


@runtime_checkable
class CandidateSource(Protocol):
    """Anything that can produce the list of TradeCandidates for a cycle.
    Strategies, scanners, and replay drivers all satisfy this Protocol."""

    async def fetch(
        self, *, buying_power_usd: Decimal,
    ) -> list[TradeCandidate]: ...


@runtime_checkable
class ExitSource(Protocol):
    """Anything that can produce ExitCandidates given the current open
    positions. ExitAggregator is the production implementation; tests
    can pass a degenerate stub returning an empty list."""

    async def fetch(self, open_positions: list[Trade]) -> list[Any]: ...


# ──────────────────────────────────────────────────────────────────────────
# AutoTrader
# ──────────────────────────────────────────────────────────────────────────
class AutoTrader:
    """Main execution service. Two long-running tasks: spawn with
    `asyncio.create_task(trader.run_entry_loop())` and
    `asyncio.create_task(trader.run_exit_loop())`, then stop both with
    `trader.request_stop()` for graceful shutdown."""

    # Named cascade kill-points. Adding a new check requires adding its
    # name here (and classifying it as data-quality vs risk below).
    DROP_BAD_QUOTE = "bad_quote"
    DROP_BAD_SPREAD = "bad_spread"
    DROP_STALE_QUOTE = "stale_quote"
    DROP_BUYING_POWER = "buying_power"
    DROP_MARGIN_CAP = "margin_cap"
    DROP_PDT_RULE = "pdt_rule"
    DROP_ALREADY_IN_POSITION = "already_in_position"
    DROP_PROCESSING_ERROR = "processing_error"
    REASON_LIVE_DISABLED = "live_trading_disabled"

    def __init__(
        self,
        *,
        settings: Settings,
        broker: BrokerInterface,
        session_factory: async_sessionmaker[AsyncSession],
        candidate_source: CandidateSource,
        exit_source: ExitSource | None = None,
        pdt_checker: PDTComplianceChecker | None = None,
        cycle_interval_seconds: float = 60.0,
        exit_interval_seconds: float = 5.0,
        recovery_sleep_seconds: float = 5.0,
        max_spread_fraction: float = 0.02,    # 2% of last
        max_quote_age_seconds: float = 5.0,
        logger: logging.Logger | None = None,
    ) -> None:
        self._settings = settings
        self._broker = broker
        self._session_factory = session_factory
        self._candidate_source = candidate_source
        # exit_source is optional so test harnesses and historical
        # configurations that pre-date the exit cascade still construct.
        # When None, the exit pass is skipped (positions stay open until
        # an exit source is wired). Production wires this in main.py.
        self._exit_source = exit_source
        self._pdt_checker = pdt_checker
        self._cycle_interval_seconds = cycle_interval_seconds
        # Exit loop runs on a tight cadence so the EXIT_TIME_STOP_SECONDS
        # contract can actually be honored. 5 s is a balance: short
        # enough that a 60 s time-stop fires within ~one tick of expiry
        # (worst-case observed hold ~= EXIT_TIME_STOP_SECONDS +
        # exit_interval_seconds + fill_latency), long enough that we
        # aren't hammering broker.get_positions / market_data on every
        # tick. Tune via the constructor in tests/replay.
        self._exit_interval_seconds = exit_interval_seconds
        self._recovery_sleep_seconds = recovery_sleep_seconds
        self._max_spread_fraction = max_spread_fraction
        self._max_quote_age_seconds = max_quote_age_seconds
        self._log = logger or logging.getLogger(__name__)
        # Single shared stop_event — request_stop() drains BOTH loops.
        self._stop_event = asyncio.Event()
        self._entry_cycle_count = 0
        self._exit_cycle_count = 0

    def request_stop(self) -> None:
        """Signal both run_entry_loop and run_exit_loop to exit at
        their next boundaries. Idempotent."""
        self._stop_event.set()

    # ── Entry loop: never permanently crashes ────────────────────────────
    async def run_entry_loop(self) -> None:
        """Background task — fetch candidates, run the pre-trade cascade,
        persist survivors. Sleeps `cycle_interval_seconds` between
        cycles. Exits when request_stop() is called."""
        while not self._stop_event.is_set():
            self._entry_cycle_count += 1
            try:
                await self._run_entry_cycle(self._entry_cycle_count)
            except asyncio.CancelledError:
                # Graceful shutdown — propagate.
                raise
            except Exception:
                # WARNING with traceback. Loop survives so transient
                # DB / broker outages don't permanently kill us.
                self._log.warning(
                    "autotrader_entry_cycle_crashed cycle=%d",
                    self._entry_cycle_count,
                    exc_info=True,
                )
                await asyncio.sleep(self._recovery_sleep_seconds)
                continue

            await asyncio.sleep(self._cycle_interval_seconds)

    # ── Exit loop: independent cadence ───────────────────────────────────
    async def run_exit_loop(self) -> None:
        """Background task — scan FILLED rows, fire any exit signals,
        update CLOSED rows in place. Ticks every `exit_interval_seconds`
        so the time-stop contract is honored independent of entry-side
        I/O latency. Same crash-isolation discipline as run_entry_loop:
        a single tick failure logs at WARNING and the loop continues."""
        while not self._stop_event.is_set():
            self._exit_cycle_count += 1
            try:
                await self._run_exit_cycle(self._exit_cycle_count)
            except asyncio.CancelledError:
                raise
            except Exception:
                self._log.warning(
                    "autotrader_exit_cycle_crashed cycle=%d",
                    self._exit_cycle_count,
                    exc_info=True,
                )
                await asyncio.sleep(self._recovery_sleep_seconds)
                continue

            await asyncio.sleep(self._exit_interval_seconds)

    # ── One entry cycle ──────────────────────────────────────────────────
    async def _run_entry_cycle(self, cycle_number: int) -> None:
        """Entry-side pre-trade cascade for one tick. The exit pass
        used to be appended here; it has moved to _run_exit_cycle on
        an independent 5 s cadence (see module docstring)."""
        stats = CycleStats(cycle_number=cycle_number)

        # Balance / positions FIRST — risk-sized strategies need the
        # bankroll snapshot before they can compute share counts.
        # (Pre-2026-05-21 these ran in the other order; the refactor
        # to dynamic sizing forced the swap.)
        balance = await self._broker.get_balance()
        positions = await self._broker.get_positions()

        # TODO(cash-account-migration): Phase 1 reads margin_buying_power_usd
        # because the current account is a margin account and the cascade's
        # buying_power gate checks the same field. The production target is
        # a CASH account (no PDT exposure), at which point this must switch
        # to cash_buying_power_usd (settled-cash buying power). The Balance
        # DTO already exposes both fields — see broker_protocol.Balance for
        # the deliberate separation. Update _pre_trade_checks at the same
        # time so sizing and gating stay on the same field.
        candidates = await self._candidate_source.fetch(
            buying_power_usd=balance.margin_buying_power_usd,
        )
        stats.candidates_in = len(candidates)

        for candidate in candidates:
            try:
                survived = await self._pre_trade_checks(
                    candidate, balance, positions, stats
                )
                if not survived:
                    continue
                if self._settings.LIVE_TRADING_ENABLED:
                    await self._submit_live(candidate)
                else:
                    await self._log_shadow_trade(candidate)
                stats.pass_()
            except Exception:
                # One bad ticker must not abort 499 others. Counter only —
                # processing_error is a system fault, not a counterfactual.
                self._log.warning(
                    "autotrader_candidate_failed symbol=%s strategy=%s",
                    candidate.symbol, candidate.strategy_tag,
                    exc_info=True,
                )
                stats.drop(self.DROP_PROCESSING_ERROR)

        # Single mandated INFO summary line per entry cycle.
        self._log.info(stats.format_summary())

    # ── One exit cycle ───────────────────────────────────────────────────
    async def _run_exit_cycle(self, cycle_number: int) -> None:
        """Exit-side tick: scan FILLED rows, run exit strategies, close
        anything that fires. Quiet by default — emits INFO only when
        closures happened. Log-flood control: at exit_interval=5s this
        runs ~17k times/day; emitting per-tick noise would drown the
        entry-cycle summary line that operators actually read."""
        closed_count = await self._evaluate_exits()
        if closed_count > 0:
            self._log.info(
                "EXIT cycle #%d | closed=%d",
                cycle_number, closed_count,
            )

    # ── Exit cascade ─────────────────────────────────────────────────────
    async def _evaluate_exits(self) -> int:
        """Evaluate open positions against the exit source; close any
        that fire. Returns the count of trades closed this cycle.

        Skipped silently if no exit_source was wired (back-compat with
        configurations that pre-date the exit cascade)."""
        if self._exit_source is None:
            return 0

        # Read OUR open positions from the audit log (status=FILLED).
        # We do NOT consult broker.get_positions() here: the audit log
        # is the source of truth for "what we opened and intend to
        # close". A position in the broker that we didn't open (out-of-
        # band activity) is intentionally out of scope.
        async with self._session_factory() as session:
            stmt = (
                select(Trade)
                .where(Trade.status == TradeStatus.FILLED)
            )
            result = await session.execute(stmt)
            open_positions = list(result.scalars())

        if not open_positions:
            return 0

        exit_candidates = await self._exit_source.fetch(open_positions)
        if not exit_candidates:
            return 0

        # Concurrent processing — each exit candidate owns its own DB
        # session (via _submit_close) and its own broker call, so they
        # are independent. asyncio.gather drops tail latency when
        # multiple positions hit a time-stop in the same tick (e.g.,
        # the 33-position backlog observed on 2026-05-21 which would
        # otherwise serialize at ~broker_rtt x N).
        #
        # Safety notes:
        #   - Each candidate has a unique trade_id (one row per FILLED
        #     position). No shared row → no write-after-write races.
        #   - _submit_close re-reads the row and checks status==FILLED
        #     before updating — defensive against any future scheduler
        #     that might race two closes on the same row.
        #   - return_exceptions=True so a single bad exit cannot poison
        #     the gather; each helper traps its own exception and logs.
        results = await asyncio.gather(
            *(self._process_exit_candidate(ec) for ec in exit_candidates),
            return_exceptions=True,
        )
        return sum(1 for r in results if r is True)

    async def _process_exit_candidate(self, exit_candidate: Any) -> bool:
        """Drive a single exit candidate through data-quality gates and
        submission. Returns True iff a CLOSED row was persisted. All
        exceptions are caught and logged at WARNING here — never
        propagated — so asyncio.gather's other coroutines complete
        even when one fails."""
        try:
            if not self._exit_data_quality_checks(exit_candidate):
                return False
            if self._settings.LIVE_TRADING_ENABLED:
                return await self._submit_close(exit_candidate)
            # Shadow mode: log intent without closing. The FILLED row
            # is left untouched and re-evaluated on the next exit tick.
            self._log.info(
                "exit_shadow_blocked trade_id=%s symbol=%s "
                "reason=%s strategy=%s",
                exit_candidate.trade_id, exit_candidate.symbol,
                exit_candidate.reason, exit_candidate.strategy_tag,
            )
            return False
        except Exception:
            self._log.warning(
                "autotrader_exit_candidate_failed trade_id=%s "
                "symbol=%s strategy=%s reason=%s",
                getattr(exit_candidate, "trade_id", "?"),
                getattr(exit_candidate, "symbol", "?"),
                getattr(exit_candidate, "strategy_tag", "?"),
                getattr(exit_candidate, "reason", "?"),
                exc_info=True,
            )
            return False

    def _exit_data_quality_checks(self, exit_candidate: Any) -> bool:
        """Slim quality gate for exit candidates. Mirrors the data-quality
        portion of the entry cascade (good quote, fresh quote) but skips
        the risk gates (buying_power, margin_cap, already_in_position)
        because closes don't consume buying power and the "already in
        position" property is REQUIRED for a close, not an obstacle.

        PDT compliance is intentionally not enforced on closes here —
        per E*TRADE's rules, closing an existing position is not what
        triggers PDT classification (opening intraday round-trips is).
        Closing late on a PDT-classified day is still allowed.

        Returns True iff the exit should proceed; False causes the
        candidate to be silently skipped this cycle (no audit row
        change — the position stays open and will be re-evaluated)."""
        quote = exit_candidate.quote
        if quote.ask_usd <= 0 or quote.bid_usd <= 0 or quote.last_usd <= 0:
            self._log.warning(
                "exit_dropped_bad_quote trade_id=%s symbol=%s",
                exit_candidate.trade_id, exit_candidate.symbol,
            )
            return False
        age_seconds = (
            datetime.now(tz=timezone.utc) - quote.received_at_utc
        ).total_seconds()
        if age_seconds > self._max_quote_age_seconds:
            self._log.warning(
                "exit_dropped_stale_quote trade_id=%s symbol=%s age=%.2fs",
                exit_candidate.trade_id, exit_candidate.symbol, age_seconds,
            )
            return False
        return True

    async def _submit_close(self, exit_candidate: Any) -> bool:
        """Submit a close order and update the existing FILLED row to
        CLOSED in place. Returns True on success, False if the row was
        already not FILLED (race with another cycle, unlikely with the
        single-worker constraint but defended anyway).

        Schema alignment: this updates the SAME trade row that was
        opened — it does NOT create a second row. The schema is
        designed for one row per round-trip, with separate columns
        for entry_price_usd / fill_price_usd / exit_price_usd."""
        # Build close-side OrderRequest. Side stays the position side
        # (long/short) per the project's "side stores position side"
        # convention; action='close' tells the broker we're exiting.
        close_order_id = self._new_order_id()
        request = OrderRequest(
            order_id=close_order_id,
            symbol=exit_candidate.symbol,
            security_type="equity",   # Phase 1: equities only
            side=exit_candidate.side,
            action="close",
            quantity=exit_candidate.quantity,
            # Marketable limit at the quote — bid for long exits,
            # ask for short exits. Same logic as BracketExit's
            # current-price computation.
            limit_price_usd=(
                exit_candidate.quote.bid_usd
                if exit_candidate.side == "long"
                else exit_candidate.quote.ask_usd
            ),
        )

        result = await self._broker.place_order(request)
        if not result.accepted:
            self._log.warning(
                "exit_broker_refused trade_id=%s symbol=%s raw=%r",
                exit_candidate.trade_id, exit_candidate.symbol, result.raw,
            )
            return False

        # exit_price_usd: prefer the broker's reported fill price; fall
        # back to the limit price we submitted (the sandbox stub
        # populates fill_price_usd directly so this branch never hits
        # in stub mode but keeps the code production-ready).
        exit_price = (
            result.fill_price_usd
            if result.fill_price_usd is not None
            else request.limit_price_usd
        )
        closed_at = datetime.now(tz=timezone.utc)

        async with self._session_factory() as session:
            row: Trade | None = await session.get(Trade, exit_candidate.trade_id)
            if row is None or row.status != TradeStatus.FILLED:
                # Race or concurrent close — abort the update so we
                # don't blow away another writer's state. Single-worker
                # invariant makes this practically impossible, but the
                # check is cheap insurance.
                self._log.warning(
                    "exit_row_not_fillable trade_id=%s status=%s",
                    exit_candidate.trade_id,
                    row.status if row else "missing",
                )
                return False

            # Realized P&L: directional move × quantity. Long gains when
            # exit > fill; short gains when exit < fill. Side multiplier
            # keeps the sign convention symmetric.
            side_mult = Decimal("1") if row.side == Side.LONG else Decimal("-1")
            qty = row.quantity_shares or row.quantity_contracts or Decimal("0")
            row.exit_price_usd = exit_price
            row.realized_pnl_usd = (exit_price - row.fill_price_usd) * qty * side_mult
            row.closed_at = closed_at
            row.status = TradeStatus.CLOSED

            # Merge the exit decision_inputs into the existing JSON.
            # Preserves entry inputs while annotating the exit.
            merged = dict(row.decision_inputs or {})
            merged["exit"] = {
                "close_order_id": close_order_id,
                "broker_close_order_id": result.broker_order_id,
                "exit_reason": exit_candidate.reason,
                "exit_price_usd": str(exit_price),
                "closed_at": closed_at.isoformat(),
                **exit_candidate.decision_inputs,
            }
            row.decision_inputs = merged

            await session.commit()

        self._log.info(
            "exit_closed trade_id=%s symbol=%s reason=%s "
            "fill_price=%s exit_price=%s realized_pnl_usd=%s",
            exit_candidate.trade_id, exit_candidate.symbol,
            exit_candidate.reason,
            row.fill_price_usd, exit_price, row.realized_pnl_usd,
        )
        return True

    # ── Cascade ──────────────────────────────────────────────────────────
    async def _pre_trade_checks(
        self,
        c: TradeCandidate,
        balance: Balance,
        positions: list[Position],
        stats: CycleStats,
    ) -> bool:
        """Returns True iff the candidate survived every check.

        Two rejection classes (Section 5.5 / Prompt 3 review):
          - Data-quality (counter only):  stats.drop(reason)
          - Risk / state  (counter + shadow row):  await _drop_risk(...)
        """

        # ── Data-quality gates ──────────────────────────────────────────
        # Broken inputs are NOT counterfactuals. Counter only; no DB row.

        # 1. Sanity: bid/ask/last must all be positive. Fail-closed.
        if (
            c.quote.ask_usd <= 0
            or c.quote.bid_usd <= 0
            or c.quote.last_usd <= 0
        ):
            stats.drop(self.DROP_BAD_QUOTE)
            return False

        # 2. Spread guard: reject illiquid / wide-quoted symbols.
        spread = c.quote.ask_usd - c.quote.bid_usd
        spread_fraction = float(spread / c.quote.last_usd)
        if spread_fraction > self._max_spread_fraction:
            stats.drop(self.DROP_BAD_SPREAD)
            return False

        # 3. Stale-quote guard: don't trust quotes older than threshold.
        age_seconds = (
            datetime.now(tz=timezone.utc) - c.quote.received_at_utc
        ).total_seconds()
        if age_seconds > self._max_quote_age_seconds:
            stats.drop(self.DROP_STALE_QUOTE)
            return False

        # ── Risk / state gates ──────────────────────────────────────────
        # Valid counterfactuals: shadow row + counter, in that order.

        # 4. PDT rule.
        if await self._violates_pdt_rule(c, balance):
            await self._drop_risk(c, stats, self.DROP_PDT_RULE)
            return False

        # 5. Notional vs. margin buying power. (Cash-only strategies
        #    would consult balance.cash_buying_power_usd instead.)
        intent_price = (
            c.limit_price_usd
            if c.limit_price_usd is not None
            else c.quote.ask_usd
        )
        notional = c.quantity * intent_price
        if notional > balance.margin_buying_power_usd:
            await self._drop_risk(c, stats, self.DROP_BUYING_POWER)
            return False

        # 6. Margin utilization cap (from Settings).
        if balance.margin_buying_power_usd > 0:
            projected_used = balance.margin_used_usd + notional
            projected_util = float(
                projected_used / balance.margin_buying_power_usd
            )
        else:
            projected_util = 1.0  # fail-closed: no buying power → block
        if projected_util > self._settings.MAX_MARGIN_UTILIZATION_PCT:
            await self._drop_risk(c, stats, self.DROP_MARGIN_CAP)
            return False

        # 7. No double-down: if we already hold the symbol, block.
        #    (Long/short distinction not yet enforced — Phase 1 posture
        #    per Prompt 3 review.)
        if any(p.symbol == c.symbol for p in positions):
            await self._drop_risk(c, stats, self.DROP_ALREADY_IN_POSITION)
            return False

        return True

    async def _violates_pdt_rule(
        self, c: TradeCandidate, balance: Balance
    ) -> bool:
        """Real PDT enforcement via the injected PDTComplianceChecker.
        If no checker is wired, this returns False (permissive) — the
        cascade slot is still reserved by the DROP_PDT_RULE constant so
        the summary line stays exhaustive."""
        if self._pdt_checker is None:
            return False
        return await self._pdt_checker.would_violate_pdt()

    # ── Forensic writes ──────────────────────────────────────────────────
    async def _drop_risk(
        self, c: TradeCandidate, stats: CycleStats, reason: str
    ) -> None:
        """Risk/state rejection: persist a SHADOW row AND increment the
        counter — for valid counterfactuals (the strategy would have
        traded but for this rule). DB write happens FIRST so a failed
        write surfaces as `processing_error`, never as a phantom risk
        count. Data-quality drops use stats.drop() directly instead."""
        await self._record_shadow_block(c, reason)
        stats.drop(reason)

    async def _record_shadow_block(
        self, c: TradeCandidate, reason: str
    ) -> None:
        """Persist a status=shadow_blocked row with the cascade reason.
        Carries strategy_tag and decision_inputs for forensic review."""
        row = self._build_trade_row(
            c, status=TradeStatus.SHADOW_BLOCKED, shadow_block_reason=reason
        )
        async with self._session_factory() as session:
            session.add(row)
            await session.commit()

    async def _log_shadow_trade(self, c: TradeCandidate) -> None:
        """For candidates that survived the cascade but live trading is
        off. Records the counterfactual that would have fired had the
        kill-switch been on — the canonical case the project's name
        comes from."""
        await self._record_shadow_block(c, self.REASON_LIVE_DISABLED)

    async def _submit_live(self, c: TradeCandidate) -> None:
        """Submit a real order, then persist the SUBMITTED row (or
        REJECTED if the broker synchronously refused)."""
        order_id = self._new_order_id()
        request = OrderRequest(
            order_id=order_id,
            symbol=c.symbol,
            security_type=c.security_type,
            side=c.side,
            action=c.action,
            quantity=c.quantity,
            limit_price_usd=c.limit_price_usd,
        )
        result = await self._broker.place_order(request)

        status = (
            TradeStatus.SUBMITTED if result.accepted else TradeStatus.REJECTED
        )
        row = self._build_trade_row(
            c, status=status, shadow_block_reason=None, order_id=order_id
        )
        row.broker_order_id = result.broker_order_id
        row.submitted_at = datetime.now(tz=timezone.utc)

        async with self._session_factory() as session:
            session.add(row)
            await session.commit()

    @staticmethod
    def _new_order_id() -> str:
        return f"at-{uuid.uuid4().hex[:16]}"

    def _build_trade_row(
        self,
        c: TradeCandidate,
        *,
        status: TradeStatus,
        shadow_block_reason: str | None,
        order_id: str | None = None,
    ) -> Trade:
        """Construct a Trade row from a TradeCandidate. Centralized so
        all rows (shadow_blocked / submitted / rejected) share identical
        field derivations and the forensic record stays consistent."""
        is_equity = c.security_type == "equity"
        sec_type = SecurityType.EQUITY if is_equity else SecurityType.OPTION
        side = Side.LONG if c.side == "long" else Side.SHORT
        intent_price = (
            c.limit_price_usd
            if c.limit_price_usd is not None
            else c.quote.ask_usd
        )
        return Trade(
            order_id=order_id or self._new_order_id(),
            broker_order_id=None,
            symbol=c.symbol,
            security_type=sec_type,
            side=side,
            quantity_shares=c.quantity if is_equity else None,
            quantity_contracts=c.quantity if not is_equity else None,
            entry_price_usd=intent_price,
            fill_price_usd=None,
            exit_price_usd=None,
            realized_pnl_usd=None,
            shadow_block_reason=shadow_block_reason,
            status=status,
            strategy_tag=c.strategy_tag,
            decision_inputs=c.decision_inputs,
        )
