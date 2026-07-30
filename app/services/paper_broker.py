"""
PaperBroker — local paper-trading broker with live quotes + internal ledger.

Forensic motivation
-------------------
The E*TRADE sandbox (Section 9, AGENTS.md) returns broken data:
$0 balances for every account, HTTP 500 on every order endpoint, and
static quotes that don't move. That makes it impossible to evaluate
a predictive entry model against real price action. PaperBroker fills
the gap:

  - REAL quotes      ← Yahoo Finance v8 chart endpoint over httpx
  - FAKE money       ← internal `_settled_cash_usd` seeded from
                       Settings.SANDBOX_STUB_BALANCE_USD
  - INTERNAL ledger  ← `_positions` dict keyed by symbol; instant
                       fills, no fill-loop required

It satisfies the same `BrokerInterface` Protocol as EtradeClient so
the AutoTrader cascade, the cascade's gates, the exit loop, and the
bankroll-snapshot sweep all work unchanged.

Limitations (Phase 1, documented intentionally)
-----------------------------------------------
* **Long-only**. Shorts are rejected at place_order with reason
  "shorts_not_supported_cash_account" — matches the cash-account
  model. A future short-capable variant would need to model margin
  liability, which the cash account does not.
* **Synthetic bid/ask**. Yahoo's chart endpoint exposes only
  `regularMarketPrice`. We synthesize a 2 bps total spread (1 bp
  each side) around it. `quote_status="YAHOO_CHART"` makes the
  provenance explicit; strategies that key off quote_status can
  treat this differently from a real top-of-book.
* **Instant fill at ask/bid**. No queue, no partial fills, no
  slippage beyond the synthetic spread. Limit price IS honored
  (rejects with reason "limit_not_crossed" if the quote moved
  above the limit between strategy decision and broker call).
* **Quote freshness**. Yahoo's `regularMarketTime` is reported in
  the `quote_time_utc` field; on weekends / holidays / pre-market
  this can be many hours old. The strategy's stale_quote gate
  catches this — paper broker does not pre-filter.

Concurrency
-----------
`place_order`, `get_balance`, `get_positions` all acquire
`self._lock` so concurrent fills (e.g. `_evaluate_exits`'s
asyncio.gather) cannot race on `_settled_cash_usd` / `_positions`.
`get_quote` is lock-free — pure HTTP read with no shared state.

Lifecycle
---------
Async context manager (matches EtradeClient pattern):

    async with PaperBroker(settings=settings) as broker:
        ...

`__aenter__` opens the httpx.AsyncClient; `__aexit__` closes it.
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

import httpx

from app.core.config import Settings
from app.services.broker_protocol import (
    Balance,
    OrderRequest,
    OrderResult,
    Position,
    Quote,
)


_LOG = logging.getLogger(__name__)

# Yahoo Finance v8 chart endpoint. Unauthenticated, returns
# `regularMarketPrice`, `regularMarketVolume`, `regularMarketTime` in
# `chart.result[0].meta`. Reliable enough for paper trading; rate-
# limited under heavy use (one request per quote fetch — typical
# cycle is a few requests, well within Yahoo's tolerance).
_YAHOO_BASE_URL = "https://query1.finance.yahoo.com/v8/finance/chart"

# Synthetic spread (TOTAL, in bps). Default 2 bps = ~1 cent on a
# $50 instrument — narrower than typical retail spreads but realistic
# for the kind of liquid ETFs we trade in Phase 1 (SPY/QQQ/IWM).
_DEFAULT_SYNTHETIC_SPREAD_BPS = 2
_BPS_DIVISOR = Decimal("10000")


class PaperBrokerError(Exception):
    """Raised by PaperBroker for quote / order failures. Cascade and
    bankroll loops catch broad Exception and log at WARNING, so this
    inherits from Exception (not BaseException)."""


@dataclass
class _PaperPosition:
    """Internal position state. Long-only in Phase 1 — PaperBroker
    rejects short opens at place_order so this dataclass never sees
    side='short'."""

    symbol: str
    security_type: str
    side: str                       # 'long' (only; shorts rejected)
    quantity: Decimal
    average_cost_usd: Decimal
    opened_at_utc: datetime


class PaperBroker:
    """In-process paper-trading broker (live quotes, fake money)."""

    def __init__(
        self,
        *,
        settings: Settings,
        synthetic_spread_bps: int = _DEFAULT_SYNTHETIC_SPREAD_BPS,
        http_timeout_seconds: float = 5.0,
        logger: logging.Logger | None = None,
    ) -> None:
        if settings.SANDBOX_STUB_BALANCE_USD is None:
            # Same fail-closed reasoning as the rest of the system:
            # ambiguous starting bankroll must halt, never default
            # silently to zero (zero-bankroll would cause sizing to
            # produce zero-quantity orders forever and the silence
            # would look like 'strategy not firing').
            raise PaperBrokerError(
                "PaperBroker requires SANDBOX_STUB_BALANCE_USD to be set "
                "(it seeds the initial _settled_cash_usd). Add a positive "
                "Decimal value to .env to use the paper broker."
            )
        self._settled_cash_usd: Decimal = settings.SANDBOX_STUB_BALANCE_USD
        self._positions: dict[str, _PaperPosition] = {}
        # Half-spread fraction precomputed once. Decimal arithmetic;
        # multiplied by last_usd in _fetch_quote to derive bid/ask.
        self._half_spread_fraction = (
            Decimal(synthetic_spread_bps) / _BPS_DIVISOR / Decimal(2)
        )
        self._http_timeout_seconds = http_timeout_seconds
        self._log = logger or logging.getLogger(__name__)
        self._client: httpx.AsyncClient | None = None
        # Serializes mutations of _settled_cash_usd / _positions, plus
        # reads that snapshot both (so consumers see a consistent view).
        # get_quote is lock-free.
        self._lock = asyncio.Lock()

    # ── Lifecycle ────────────────────────────────────────────────────────
    async def __aenter__(self) -> "PaperBroker":
        # Yahoo blocks the default httpx UA with 429 under sustained
        # load. A simple identifier UA stays reliable.
        self._client = httpx.AsyncClient(
            timeout=self._http_timeout_seconds,
            headers={
                "User-Agent": (
                    "Mozilla/5.0 (PaperBroker; "
                    "ETrader-AutoTrader paper-trading client)"
                ),
            },
        )
        self._log.info(
            "paper_broker_started settled_cash_usd=%s spread_bps=%s",
            self._settled_cash_usd,
            int(self._half_spread_fraction * _BPS_DIVISOR * 2),
        )
        return self

    async def __aexit__(self, *_exc: Any) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None
        self._log.info(
            "paper_broker_stopped final_settled_cash_usd=%s open_positions=%d",
            self._settled_cash_usd, len(self._positions),
        )

    # ── Balance ──────────────────────────────────────────────────────────
    async def get_balance(self) -> Balance:
        """Cash-account snapshot. NAV = settled_cash + sum(MV of positions).

        Fans out get_quote per held position to mark to market.
        Failures fall back to average cost (treats unmarketable
        positions as break-even rather than zero — safer for the
        bankroll snapshot)."""
        async with self._lock:
            cash = self._settled_cash_usd
            positions_value = await self._compute_positions_value_usd()
            nav = cash + positions_value
        return Balance(
            cash_usd=cash,
            cash_buying_power_usd=cash,
            # Cash account: margin BP == cash BP. The cascade's
            # buying_power gate consults margin_buying_power_usd, so
            # keeping them aligned keeps the gate semantics correct.
            margin_buying_power_usd=cash,
            margin_used_usd=Decimal("0"),
            account_value_usd=nav,
            margin_utilization_pct=0.0,
        )

    # ── Positions ────────────────────────────────────────────────────────
    async def get_positions(self) -> list[Position]:
        """Return a mark-to-market snapshot of all open positions.

        Fans out get_quote per position concurrently (asyncio.gather)
        to keep latency bounded by the slowest single request rather
        than the sum.
        """
        async with self._lock:
            if not self._positions:
                return []
            symbols = list(self._positions.keys())
            prices = await asyncio.gather(
                *(self._safe_current_price(s) for s in symbols),
            )
            snapshots: list[Position] = []
            for pos, price in zip(self._positions.values(), prices):
                # Fall back to average cost when the quote fetch
                # failed (treats unmarketable position as break-even).
                current = price if price is not None else pos.average_cost_usd
                market_value = current * pos.quantity
                unrealized_pnl = (
                    (current - pos.average_cost_usd) * pos.quantity
                )
                snapshots.append(Position(
                    symbol=pos.symbol,
                    security_type=pos.security_type,
                    quantity_shares=(
                        pos.quantity if pos.security_type == "equity" else None
                    ),
                    quantity_contracts=(
                        pos.quantity if pos.security_type == "option" else None
                    ),
                    average_cost_usd=pos.average_cost_usd,
                    market_value_usd=market_value,
                    unrealized_pnl_usd=unrealized_pnl,
                ))
        return snapshots

    async def _compute_positions_value_usd(self) -> Decimal:
        """Internal: sum of market value across positions. Caller must
        hold self._lock."""
        if not self._positions:
            return Decimal("0")
        symbols = list(self._positions.keys())
        prices = await asyncio.gather(
            *(self._safe_current_price(s) for s in symbols),
        )
        total = Decimal("0")
        for pos, price in zip(self._positions.values(), prices):
            mark = price if price is not None else pos.average_cost_usd
            total += mark * pos.quantity
        return total

    async def _safe_current_price(self, symbol: str) -> Decimal | None:
        """Try to fetch the current price; return None on any failure
        (caller falls back to average cost)."""
        try:
            quote = await self._fetch_quote(symbol)
            return quote.last_usd
        except Exception:
            self._log.warning(
                "paper_broker_quote_failed symbol=%s", symbol,
                exc_info=True,
            )
            return None

    # ── Quote ────────────────────────────────────────────────────────────
    async def get_quote(self, symbol: str) -> Quote:
        """Fetch a live quote from Yahoo Finance's v8 chart endpoint."""
        return await self._fetch_quote(symbol)

    async def _fetch_quote(self, symbol: str) -> Quote:
        if self._client is None:
            raise PaperBrokerError(
                "PaperBroker.get_quote called before __aenter__ "
                "(paper broker not started)"
            )
        url = f"{_YAHOO_BASE_URL}/{symbol}"
        params = {"interval": "1m", "range": "1d"}
        try:
            response = await self._client.get(url, params=params)
            response.raise_for_status()
            payload = response.json()
        except httpx.HTTPError as e:
            raise PaperBrokerError(
                f"yahoo_chart_request_failed symbol={symbol} error={e!r}"
            ) from e

        # Validate Yahoo's response envelope before reading meta.
        chart = payload.get("chart") or {}
        if chart.get("error"):
            raise PaperBrokerError(
                f"yahoo_chart_error symbol={symbol} "
                f"error={chart['error']!r}"
            )
        results = chart.get("result") or []
        if not results:
            raise PaperBrokerError(
                f"yahoo_chart_empty_result symbol={symbol}"
            )
        meta = results[0].get("meta") or {}
        last = meta.get("regularMarketPrice")
        if last is None or float(last) <= 0:
            raise PaperBrokerError(
                f"yahoo_chart_missing_price symbol={symbol} meta={meta!r}"
            )

        # Lift to Decimal via str() to dodge float-repr drift.
        last_usd = Decimal(str(last))
        half_spread = last_usd * self._half_spread_fraction
        bid_usd = last_usd - half_spread
        ask_usd = last_usd + half_spread

        volume_today = int(meta.get("regularMarketVolume") or 0)

        # Yahoo reports regularMarketTime in epoch seconds (UTC).
        market_time_epoch = meta.get("regularMarketTime")
        if market_time_epoch is not None:
            quote_time = datetime.fromtimestamp(
                float(market_time_epoch), tz=timezone.utc,
            )
        else:
            quote_time = datetime.now(tz=timezone.utc)
        received_at = datetime.now(tz=timezone.utc)

        return Quote(
            symbol=symbol,
            bid_usd=bid_usd,
            ask_usd=ask_usd,
            last_usd=last_usd,
            volume=volume_today,
            # Honest provenance: this is NOT a real top-of-book; it is
            # Yahoo's chart endpoint's last price with a synthetic spread.
            # Strategies that key on quote_status can treat this differently.
            quote_status="YAHOO_CHART",
            quote_time_utc=quote_time,
            received_at_utc=received_at,
            raw=payload,
        )

    # ── Order placement ─────────────────────────────────────────────────
    async def place_order(self, request: OrderRequest) -> OrderResult:
        """Simulate an instant fill against a fresh Yahoo quote.

        Long-only in Phase 1: shorts return accepted=False with reason
        "shorts_not_supported_cash_account".

        Returns an OrderResult with `accepted=True` and an explicit
        `fill_price_usd` on success. On failure, `accepted=False` and
        `raw` carries the rejection reason so the cascade can persist
        the structured cause in the audit row's `raw` field.
        """
        async with self._lock:
            return await self._place_order_locked(request)

    async def _place_order_locked(
        self, request: OrderRequest
    ) -> OrderResult:
        broker_order_id = f"PAPER-{request.order_id}"

        # Cash-account model: shorts not supported (cash accounts
        # cannot borrow shares). Explicit rejection with structured
        # raw so the cascade can write the reason to the audit row.
        if request.side == "short":
            return OrderResult(
                order_id=request.order_id,
                broker_order_id=None,
                accepted=False,
                fill_price_usd=None,
                raw={
                    "reason": "shorts_not_supported_cash_account",
                    "request_action": request.action,
                    "request_side": request.side,
                },
            )

        # Fresh quote — fill is computed against current market, not
        # the strategy's stale snapshot.
        try:
            quote = await self._fetch_quote(request.symbol)
        except Exception as e:
            return OrderResult(
                order_id=request.order_id,
                broker_order_id=None,
                accepted=False,
                fill_price_usd=None,
                raw={"reason": "quote_fetch_failed", "error": repr(e)},
            )

        if request.action == "open":
            return self._open_long(request, quote, broker_order_id)
        if request.action == "close":
            return self._close_long(request, quote, broker_order_id)
        return OrderResult(
            order_id=request.order_id,
            broker_order_id=None,
            accepted=False,
            fill_price_usd=None,
            raw={"reason": "unknown_action", "action": request.action},
        )

    def _open_long(
        self,
        request: OrderRequest,
        quote: Quote,
        broker_order_id: str,
    ) -> OrderResult:
        """Marketable limit at the ask. Rejects if limit not crossed or
        if settled cash insufficient. Caller holds self._lock."""
        fill_price = quote.ask_usd
        if (
            request.limit_price_usd is not None
            and fill_price > request.limit_price_usd
        ):
            return OrderResult(
                order_id=request.order_id,
                broker_order_id=None,
                accepted=False,
                fill_price_usd=None,
                raw={
                    "reason": "limit_not_crossed",
                    "limit_price_usd": str(request.limit_price_usd),
                    "ask_usd": str(quote.ask_usd),
                },
            )
        cost = fill_price * request.quantity
        if cost > self._settled_cash_usd:
            return OrderResult(
                order_id=request.order_id,
                broker_order_id=None,
                accepted=False,
                fill_price_usd=None,
                raw={
                    "reason": "insufficient_settled_cash",
                    "cost_usd": str(cost),
                    "settled_cash_usd": str(self._settled_cash_usd),
                },
            )

        # Apply the fill. If a position already exists for this symbol,
        # recompute the cost basis (weighted average). The cascade's
        # already_in_position gate normally prevents this branch, but
        # handling it correctly keeps the broker honest if a future
        # strategy supports pyramiding.
        self._settled_cash_usd -= cost
        existing = self._positions.get(request.symbol)
        if existing is not None:
            new_qty = existing.quantity + request.quantity
            existing.average_cost_usd = (
                (existing.average_cost_usd * existing.quantity)
                + (fill_price * request.quantity)
            ) / new_qty
            existing.quantity = new_qty
        else:
            self._positions[request.symbol] = _PaperPosition(
                symbol=request.symbol,
                security_type=request.security_type,
                side="long",
                quantity=request.quantity,
                average_cost_usd=fill_price,
                opened_at_utc=datetime.now(tz=timezone.utc),
            )

        self._log.info(
            "paper_broker_open_filled symbol=%s qty=%s "
            "fill_price=%s settled_cash=%s",
            request.symbol, request.quantity,
            fill_price, self._settled_cash_usd,
        )
        return OrderResult(
            order_id=request.order_id,
            broker_order_id=broker_order_id,
            accepted=True,
            fill_price_usd=fill_price,
            raw={
                "action": "open",
                "side": "long",
                "fill_price_usd": str(fill_price),
                "cost_usd": str(cost),
                "settled_cash_usd_after": str(self._settled_cash_usd),
            },
        )

    def _close_long(
        self,
        request: OrderRequest,
        quote: Quote,
        broker_order_id: str,
    ) -> OrderResult:
        """Close at the bid. Rejects if no open position or if close
        quantity exceeds held quantity. Caller holds self._lock."""
        existing = self._positions.get(request.symbol)
        if existing is None or existing.side != "long":
            return OrderResult(
                order_id=request.order_id,
                broker_order_id=None,
                accepted=False,
                fill_price_usd=None,
                raw={
                    "reason": "no_open_position",
                    "symbol": request.symbol,
                },
            )
        if request.quantity > existing.quantity:
            return OrderResult(
                order_id=request.order_id,
                broker_order_id=None,
                accepted=False,
                fill_price_usd=None,
                raw={
                    "reason": "close_quantity_exceeds_position",
                    "request_qty": str(request.quantity),
                    "position_qty": str(existing.quantity),
                },
            )
        fill_price = quote.bid_usd
        proceeds = fill_price * request.quantity
        self._settled_cash_usd += proceeds
        existing.quantity -= request.quantity
        if existing.quantity == 0:
            del self._positions[request.symbol]

        self._log.info(
            "paper_broker_close_filled symbol=%s qty=%s "
            "fill_price=%s settled_cash=%s",
            request.symbol, request.quantity,
            fill_price, self._settled_cash_usd,
        )
        return OrderResult(
            order_id=request.order_id,
            broker_order_id=broker_order_id,
            accepted=True,
            fill_price_usd=fill_price,
            raw={
                "action": "close",
                "side": "long",
                "fill_price_usd": str(fill_price),
                "proceeds_usd": str(proceeds),
                "settled_cash_usd_after": str(self._settled_cash_usd),
            },
        )
