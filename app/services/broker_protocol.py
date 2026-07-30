"""
Broker contract — abstract Protocol that all broker implementations satisfy.

Forensic motivation
-------------------
Business logic (signal generation, risk gates, P&L tracking) depends on this
Protocol, NEVER on a concrete client class. This decouples the trading logic
from any single broker's quirks and lets us swap in a paper-trading client,
a replay client for backtests, or a different broker (Alpaca, IBKR) without
touching the strategy code.

All methods are async because the trading event loop must never block on I/O.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, Protocol, runtime_checkable


@dataclass(frozen=True)
class Quote:
    """Snapshot quote returned by the broker.

    `quote_time_utc` is the broker's reported timestamp; `received_at_utc`
    is when our process saw it. Stale-quote checks use the received-at
    delta — the broker's clock can drift, so it's untrustworthy in
    isolation.

    `quote_status` mirrors E*TRADE's vintage label ("REALTIME", "DELAYED",
    "CLOSING", ...). MarketDataService warns operators when DELAYED data
    is served (Section 8.7).

    `volume` is the total volume traded today on the underlying — an
    integer (number of shares for equity, contracts for option). Carried
    on the DTO so liquidity-aware strategies don't need to re-parse `raw`.

    `raw` retains the original payload for forensic re-parse.
    """
    symbol: str
    bid_usd: Decimal
    ask_usd: Decimal
    last_usd: Decimal
    volume: int
    quote_status: str
    quote_time_utc: datetime           # UTC, tz-aware
    received_at_utc: datetime          # UTC, tz-aware
    raw: dict[str, Any]


@dataclass(frozen=True)
class Bar:
    """A single OHLCV bar over a bounded time interval.

    Used by MarketDataInterface.get_bars() to feed ML-style strategies
    that need historical price action — distinct from Quote, which is a
    point-in-time top-of-book snapshot. The trades table and the
    forensic spine are still per-trade rows; Bar is a transient DTO
    consumed by strategy feature pipelines and NOT persisted.

    Conventions
    -----------
    * `timestamp_utc` is the bar's START time, tz-aware UTC. The bar
      covers ``[timestamp_utc, timestamp_utc + timeframe)``. Yahoo's
      `timestamp[]` array is start-of-bar, so a Yahoo-backed
      implementation maps directly.
    * `open`, `high`, `low`, `close` are USD `Decimal` (matches the
      trades-table `Numeric(18,4)` precision; no float drift in
      feature computations).
    * `volume` is an `int` — total shares traded during the bar.
      Same convention as Quote.volume (counts are not money).
    """

    timestamp_utc: datetime            # UTC, tz-aware; bar START time
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int


@dataclass(frozen=True)
class Position:
    """A single open position. Exactly one of quantity_shares /
    quantity_contracts is populated, matching `security_type`."""
    symbol: str
    security_type: str                 # 'equity' | 'option'
    quantity_shares: Decimal | None
    quantity_contracts: Decimal | None
    average_cost_usd: Decimal
    market_value_usd: Decimal
    unrealized_pnl_usd: Decimal


@dataclass(frozen=True)
class Balance:
    """Account-level balance snapshot. All amounts USD.

    Cash and margin buying power are EXPLICITLY SEPARATED to prevent
    Reg-T calls. A Reg-T margin call is triggered by exceeding *margin*
    buying power; a cash-account violation is exceeding *cash* buying
    power on an unsettled trade. Sizing logic must consult the right
    field for the right account/strategy type — there is no single
    'buying_power_usd' on this DTO on purpose, so a typo can't silently
    pick the wrong rule.
    """
    cash_usd: Decimal
    cash_buying_power_usd: Decimal       # tradeable on cash account rules (settled funds only)
    margin_buying_power_usd: Decimal     # tradeable on margin (typically 2× equity for Reg-T)
    margin_used_usd: Decimal
    account_value_usd: Decimal
    margin_utilization_pct: float        # margin_used_usd / margin_buying_power_usd


@dataclass(frozen=True)
class OrderRequest:
    """Order intent passed to the broker.

    `order_id` is OUR internal id (already written to the trades table at
    intent time); the broker assigns its own id on accept and we record it
    as broker_order_id.
    """
    order_id: str
    symbol: str
    security_type: str                 # 'equity' | 'option'
    side: str                          # 'long' | 'short' (POSITION side)
    action: str                        # 'open' | 'close'
    quantity: Decimal                  # shares for equity, contracts for option
    limit_price_usd: Decimal | None    # None = market order


@dataclass(frozen=True)
class OrderResult:
    """Result of placing an order.

    `accepted=False` does NOT necessarily mean a transport failure — it can
    be a synchronous broker rejection (e.g., insufficient buying power);
    `raw` carries the broker payload for forensic re-parse.
    """
    order_id: str
    broker_order_id: str | None
    accepted: bool
    fill_price_usd: Decimal | None
    raw: dict[str, Any]


@runtime_checkable
class BrokerInterface(Protocol):
    """Abstract broker contract. All methods are async; implementations
    must be safe to call from the trading event loop."""

    async def get_balance(self) -> Balance: ...

    async def get_positions(self) -> list[Position]: ...

    async def get_quote(self, symbol: str) -> Quote: ...

    async def place_order(self, request: OrderRequest) -> OrderResult: ...
