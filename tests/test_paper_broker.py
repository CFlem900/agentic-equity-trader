"""
PaperBroker tests — cash ledger, position lifecycle, rejection paths.

PaperBroker is the single point of failure for paper-trading mode: a
sizing bug here silently corrupts every paper-traded P&L decision the
cascade ever makes. These tests pin the contract on:

  - Construction validation (fail-closed on missing stub balance)
  - Open long: cash decreases, position added, fill at ask
  - Close long: cash increases, position removed, fill at bid
  - Pyramid open: weighted-average cost recomputed correctly
  - Short rejection (cash-account model)
  - Insufficient settled cash rejection
  - Limit-not-crossed rejection (quote moved above strategy's limit)
  - No-open-position rejection on close
  - Close-quantity-exceeds-held rejection
  - Quote-fetch-failed surfaces as structured OrderResult rejection
  - get_balance cash-account symmetry (margin BP == cash BP, no margin)
  - get_positions mark-to-market math

Tests bypass the real Yahoo HTTP layer by monkeypatching `_fetch_quote`
on the PaperBroker instance — the place_order / cash / positions logic
is tested in isolation from Yahoo's availability. One small integration
test asserts that the unconfigured broker correctly errors when
`_fetch_quote` is called before `__aenter__`.
"""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

import pytest

from app.core.config import Settings
from app.services.broker_protocol import OrderRequest, Quote
from app.services.paper_broker import PaperBroker, PaperBrokerError


# ─────────────────────────────────────────────────────────────────────────
# Builders
# ─────────────────────────────────────────────────────────────────────────
def _make_settings(
    *,
    test_database_url: str,
    stub_balance: Decimal | None = Decimal("10000"),
) -> Settings:
    """Minimum Settings to construct PaperBroker. DATABASE_URL is
    required by Pydantic validation but PaperBroker never opens it."""
    return Settings(
        ETRADE_CONSUMER_KEY="dummy",
        ETRADE_CONSUMER_SECRET="dummy",
        ETRADE_ACCESS_TOKEN="dummy",
        ETRADE_ACCESS_SECRET="dummy",
        ETRADE_ACCOUNT_ID_KEY="dummy",
        IS_SANDBOX_MODE=True,
        SANDBOX_STUB_BALANCE_USD=stub_balance,
        DATABASE_URL=test_database_url,
    )


def _make_quote(
    symbol: str, last: str, *, spread_cents: int = 2,
) -> Quote:
    """Build a Quote DTO for tests. ask = last + spread_cents/100,
    bid = last - spread_cents/100. Each cent is one side of the spread."""
    now = datetime.now(tz=timezone.utc)
    last_d = Decimal(last)
    half = Decimal(spread_cents) / Decimal("100")
    return Quote(
        symbol=symbol,
        bid_usd=last_d - half,
        ask_usd=last_d + half,
        last_usd=last_d,
        volume=100_000,
        quote_status="TEST",
        quote_time_utc=now,
        received_at_utc=now,
        raw={"test": True},
    )


def _install_fake_quote(
    broker: PaperBroker,
    quotes: dict[str, Quote],
    errors: dict[str, Exception] | None = None,
) -> None:
    """Replace `broker._fetch_quote` with a stub that returns the
    pre-canned `quotes[symbol]` or raises `errors[symbol]` if set.

    Instance-level override (not class-level) so test isolation
    survives even if pytest-asyncio shares fixtures across tests."""
    _errors = errors or {}

    async def fake_fetch(symbol: str) -> Quote:
        if symbol in _errors:
            raise _errors[symbol]
        if symbol not in quotes:
            raise PaperBrokerError(f"no_test_quote symbol={symbol}")
        return quotes[symbol]

    broker._fetch_quote = fake_fetch  # type: ignore[method-assign]


def _open(
    *,
    symbol: str = "AAPL",
    quantity: Decimal = Decimal("10"),
    limit_price_usd: Decimal | None = None,
    side: str = "long",
    order_id: str = "test-open-001",
) -> OrderRequest:
    return OrderRequest(
        order_id=order_id,
        symbol=symbol,
        security_type="equity",
        side=side,
        action="open",
        quantity=quantity,
        limit_price_usd=limit_price_usd,
    )


def _close(
    *,
    symbol: str = "AAPL",
    quantity: Decimal = Decimal("10"),
    side: str = "long",
    order_id: str = "test-close-001",
) -> OrderRequest:
    return OrderRequest(
        order_id=order_id,
        symbol=symbol,
        security_type="equity",
        side=side,
        action="close",
        quantity=quantity,
        limit_price_usd=None,
    )


# ─────────────────────────────────────────────────────────────────────────
# Construction
# ─────────────────────────────────────────────────────────────────────────
def test_construction_without_stub_balance_raises(test_database_url):
    """Fail-closed: a None bankroll seed must halt construction, not
    silently default to zero (which would look like 'strategy not
    firing' because every order would be rejected for insufficient
    cash)."""
    settings = _make_settings(
        stub_balance=None, test_database_url=test_database_url,
    )
    with pytest.raises(PaperBrokerError, match="SANDBOX_STUB_BALANCE_USD"):
        PaperBroker(settings=settings)


@pytest.mark.asyncio
async def test_fetch_quote_before_aenter_raises(test_database_url):
    """A get_quote call before __aenter__ (i.e. without the httpx
    AsyncClient initialized) must raise with a clear message, not
    NoneType-attribute-error somewhere downstream."""
    broker = PaperBroker(
        settings=_make_settings(test_database_url=test_database_url),
    )
    with pytest.raises(PaperBrokerError, match="before __aenter__"):
        await broker.get_quote("AAPL")


# ─────────────────────────────────────────────────────────────────────────
# Open long — happy path + math
# ─────────────────────────────────────────────────────────────────────────
@pytest.mark.asyncio
async def test_open_long_fills_at_ask_and_deducts_cash(test_database_url):
    """Fill price = ask. Cash decreases by qty × ask. Position added
    with average_cost = ask."""
    broker = PaperBroker(
        settings=_make_settings(
            test_database_url=test_database_url,
            stub_balance=Decimal("10000"),
        )
    )
    _install_fake_quote(
        broker, {"AAPL": _make_quote("AAPL", "100.00", spread_cents=2)}
    )
    # ask = 100.02 (last + spread/2 cents)
    result = await broker.place_order(_open(quantity=Decimal("10")))

    assert result.accepted is True
    assert result.fill_price_usd == Decimal("100.02")
    assert result.broker_order_id == "PAPER-test-open-001"
    # Cash deducted: 10 × 100.02 = 1000.20
    assert broker._settled_cash_usd == Decimal("10000") - Decimal("1000.20")
    # Position recorded
    assert "AAPL" in broker._positions
    pos = broker._positions["AAPL"]
    assert pos.quantity == Decimal("10")
    assert pos.average_cost_usd == Decimal("100.02")
    assert pos.side == "long"
    # raw payload carries structured fill detail for the audit row
    assert result.raw["action"] == "open"
    assert result.raw["cost_usd"] == "1000.20"


@pytest.mark.asyncio
async def test_open_long_pyramid_recomputes_weighted_avg_cost(
    test_database_url,
):
    """Two opens for the same symbol at different prices: avg_cost
    must be the share-weighted average.

      Open 10 @ 100.02  → avg = 100.02, qty = 10
      Open 10 @ 110.02  → avg = (10×100.02 + 10×110.02)/20 = 105.02
                          qty = 20

    The cascade's already_in_position gate normally prevents this
    branch from firing in production, but the broker must still
    compute it correctly — otherwise a future pyramiding strategy
    would silently corrupt its cost basis."""
    broker = PaperBroker(
        settings=_make_settings(
            test_database_url=test_database_url,
            stub_balance=Decimal("100000"),
        )
    )
    quotes = {"AAPL": _make_quote("AAPL", "100.00", spread_cents=2)}
    _install_fake_quote(broker, quotes)
    await broker.place_order(
        _open(quantity=Decimal("10"), order_id="t-1")
    )

    # Move the market and place a second open.
    quotes["AAPL"] = _make_quote("AAPL", "110.00", spread_cents=2)
    await broker.place_order(
        _open(quantity=Decimal("10"), order_id="t-2")
    )

    pos = broker._positions["AAPL"]
    assert pos.quantity == Decimal("20")
    assert pos.average_cost_usd == Decimal("105.02")


# ─────────────────────────────────────────────────────────────────────────
# Close long — happy path + math
# ─────────────────────────────────────────────────────────────────────────
@pytest.mark.asyncio
async def test_close_long_fills_at_bid_and_adds_proceeds(test_database_url):
    """Open then close. Close fill = bid (NOT ask). Cash returns by
    qty × bid. Position removed from dict."""
    broker = PaperBroker(
        settings=_make_settings(
            test_database_url=test_database_url,
            stub_balance=Decimal("10000"),
        )
    )
    quotes = {"AAPL": _make_quote("AAPL", "100.00", spread_cents=2)}
    _install_fake_quote(broker, quotes)
    await broker.place_order(
        _open(quantity=Decimal("10"), order_id="t-open")
    )
    # After open: cash = 10000 - 1000.20 = 8999.80

    # Move market up; close at the new bid.
    quotes["AAPL"] = _make_quote("AAPL", "110.00", spread_cents=2)
    result = await broker.place_order(
        _close(quantity=Decimal("10"), order_id="t-close")
    )

    assert result.accepted is True
    assert result.fill_price_usd == Decimal("109.98")   # bid at 110.00 last
    # Cash after close: 8999.80 + 10 × 109.98 = 10099.60
    assert broker._settled_cash_usd == Decimal("10099.60")
    assert "AAPL" not in broker._positions
    assert result.raw["action"] == "close"
    assert result.raw["proceeds_usd"] == "1099.80"


# ─────────────────────────────────────────────────────────────────────────
# Rejection paths
# ─────────────────────────────────────────────────────────────────────────
@pytest.mark.asyncio
async def test_short_open_rejected_cash_account(test_database_url):
    """Cash accounts cannot short. Reject with structured raw so the
    audit row records the specific reason."""
    broker = PaperBroker(
        settings=_make_settings(test_database_url=test_database_url),
    )
    _install_fake_quote(broker, {"AAPL": _make_quote("AAPL", "100.00")})

    result = await broker.place_order(
        _open(side="short", order_id="t-short")
    )
    assert result.accepted is False
    assert result.fill_price_usd is None
    assert result.broker_order_id is None
    assert result.raw["reason"] == "shorts_not_supported_cash_account"
    # No state mutation — cash unchanged, no position created
    assert broker._settled_cash_usd == Decimal("10000")
    assert broker._positions == {}


@pytest.mark.asyncio
async def test_open_long_insufficient_cash_rejected(test_database_url):
    """Order cost > settled cash → reject with structured raw and no
    state mutation."""
    broker = PaperBroker(
        settings=_make_settings(
            test_database_url=test_database_url,
            stub_balance=Decimal("100"),    # tiny
        )
    )
    _install_fake_quote(
        broker, {"AAPL": _make_quote("AAPL", "100.00")}
    )

    # 10 × 100.02 = 1000.20 > 100 cash
    result = await broker.place_order(_open(quantity=Decimal("10")))

    assert result.accepted is False
    assert result.raw["reason"] == "insufficient_settled_cash"
    assert result.raw["cost_usd"] == "1000.20"
    assert result.raw["settled_cash_usd"] == "100"
    # No state mutation
    assert broker._settled_cash_usd == Decimal("100")
    assert broker._positions == {}


@pytest.mark.asyncio
async def test_open_long_limit_not_crossed_rejected(test_database_url):
    """Limit price below current ask → reject. Honors marketable-limit
    semantics: strategy submits at the ask it saw, but the quote may
    have moved up by the time the broker fetches a fresh one."""
    broker = PaperBroker(
        settings=_make_settings(test_database_url=test_database_url),
    )
    _install_fake_quote(
        broker, {"AAPL": _make_quote("AAPL", "100.00")}    # ask = 100.02
    )

    # Strategy's limit is 100.00 but live ask is 100.02 → not crossed
    result = await broker.place_order(
        _open(quantity=Decimal("10"), limit_price_usd=Decimal("100.00"))
    )

    assert result.accepted is False
    assert result.raw["reason"] == "limit_not_crossed"
    assert result.raw["limit_price_usd"] == "100.00"
    assert result.raw["ask_usd"] == "100.02"
    # No state mutation
    assert broker._settled_cash_usd == Decimal("10000")
    assert broker._positions == {}


@pytest.mark.asyncio
async def test_close_without_open_position_rejected(test_database_url):
    """Close on a symbol we don't hold → reject. No phantom cash
    inflow, no negative position."""
    broker = PaperBroker(
        settings=_make_settings(test_database_url=test_database_url),
    )
    _install_fake_quote(broker, {"AAPL": _make_quote("AAPL", "100.00")})

    result = await broker.place_order(_close(quantity=Decimal("10")))

    assert result.accepted is False
    assert result.raw["reason"] == "no_open_position"
    assert result.raw["symbol"] == "AAPL"
    assert broker._settled_cash_usd == Decimal("10000")    # unchanged


@pytest.mark.asyncio
async def test_close_quantity_exceeds_position_rejected(test_database_url):
    """Close 20 shares when we hold 10 → reject. Cannot oversell."""
    broker = PaperBroker(
        settings=_make_settings(test_database_url=test_database_url),
    )
    _install_fake_quote(broker, {"AAPL": _make_quote("AAPL", "100.00")})
    await broker.place_order(_open(quantity=Decimal("10"), order_id="t-o"))

    result = await broker.place_order(
        _close(quantity=Decimal("20"), order_id="t-c")
    )

    assert result.accepted is False
    assert result.raw["reason"] == "close_quantity_exceeds_position"
    assert result.raw["request_qty"] == "20"
    assert result.raw["position_qty"] == "10"
    # Position untouched
    assert broker._positions["AAPL"].quantity == Decimal("10")


@pytest.mark.asyncio
async def test_quote_fetch_failure_surfaces_as_structured_rejection(
    test_database_url,
):
    """Yahoo down → place_order returns structured rejection with the
    error in raw, NOT a propagated exception. The cascade catches
    Exception per-candidate but we want the structured form so the
    audit row gets a precise reason."""
    broker = PaperBroker(
        settings=_make_settings(test_database_url=test_database_url),
    )
    _install_fake_quote(
        broker,
        quotes={},
        errors={"AAPL": PaperBrokerError("yahoo_chart_request_failed")},
    )

    result = await broker.place_order(_open(quantity=Decimal("10")))

    assert result.accepted is False
    assert result.raw["reason"] == "quote_fetch_failed"
    assert "yahoo_chart_request_failed" in result.raw["error"]


# ─────────────────────────────────────────────────────────────────────────
# Balance + positions reporting
# ─────────────────────────────────────────────────────────────────────────
@pytest.mark.asyncio
async def test_get_balance_cash_account_symmetry(test_database_url):
    """Cash account model: margin_buying_power_usd == cash_buying_power_usd
    == cash_usd. margin_used = 0. NAV = cash + sum(position MV)."""
    broker = PaperBroker(
        settings=_make_settings(
            test_database_url=test_database_url,
            stub_balance=Decimal("10000"),
        )
    )
    _install_fake_quote(broker, {"AAPL": _make_quote("AAPL", "100.00")})
    await broker.place_order(_open(quantity=Decimal("10")))
    # After open: cash = 10000 - 1000.20 = 8999.80
    # Position MV at last (100.00) × qty (10) = 1000.00
    # NAV = 8999.80 + 1000.00 = 9999.80

    balance = await broker.get_balance()

    assert balance.cash_usd == Decimal("8999.80")
    assert balance.cash_buying_power_usd == Decimal("8999.80")
    assert balance.margin_buying_power_usd == Decimal("8999.80")
    assert balance.margin_used_usd == Decimal("0")
    assert balance.account_value_usd == Decimal("9999.80")
    assert balance.margin_utilization_pct == 0.0


@pytest.mark.asyncio
async def test_get_positions_marks_to_market(test_database_url):
    """Position MV uses CURRENT quote, unrealized PnL = (current - cost) × qty."""
    broker = PaperBroker(
        settings=_make_settings(test_database_url=test_database_url),
    )
    quotes = {"AAPL": _make_quote("AAPL", "100.00")}
    _install_fake_quote(broker, quotes)
    await broker.place_order(_open(quantity=Decimal("10")))
    # Position avg_cost = 100.02

    # Mark up the price
    quotes["AAPL"] = _make_quote("AAPL", "110.00")

    positions = await broker.get_positions()

    assert len(positions) == 1
    pos = positions[0]
    assert pos.symbol == "AAPL"
    assert pos.security_type == "equity"
    assert pos.quantity_shares == Decimal("10")
    assert pos.quantity_contracts is None
    assert pos.average_cost_usd == Decimal("100.02")
    # current last = 110.00, MV = 1100.00
    assert pos.market_value_usd == Decimal("1100.00")
    # uPnL = (110.00 - 100.02) × 10 = 99.80
    assert pos.unrealized_pnl_usd == Decimal("99.80")


@pytest.mark.asyncio
async def test_get_positions_empty_returns_empty_list(test_database_url):
    """No open positions → empty list. Must NOT raise, must NOT fan
    out any quote fetches (verified by setting no fake quote)."""
    broker = PaperBroker(
        settings=_make_settings(test_database_url=test_database_url),
    )
    # Don't install any fake quote; if the implementation tries to
    # fetch one for an empty positions dict, this test catches it.
    positions = await broker.get_positions()
    assert positions == []
