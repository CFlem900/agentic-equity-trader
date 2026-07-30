"""
Single-flight + failure-propagation tests for EtradeMarketDataService.

Both tests exercise the asyncio.Future-based de-dup pattern that's the
single most error-prone part of the service. If a future maintainer
accidentally moves the cache-lock release point, drops the inflight
cleanup on the failure path, or skips set_exception, these tests fail
loudly. That's the entire point of having them in CI.
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from decimal import Decimal
from typing import Awaitable, Callable

import pytest

from app.services.broker_protocol import Quote
from app.services.etrade_client import EtradeRateLimited
from app.services.market_data import (
    EtradeMarketDataService,
    MarketDataError,
)


def _make_quote(symbol: str = "AAPL") -> Quote:
    """Realistic Quote fixture; quote_status='REALTIME' so the vintage
    check stays silent during these tests."""
    now = datetime.now(tz=timezone.utc)
    return Quote(
        symbol=symbol,
        bid_usd=Decimal("150.10"),
        ask_usd=Decimal("150.12"),
        last_usd=Decimal("150.11"),
        volume=1_000_000,
        quote_status="REALTIME",
        quote_time_utc=now,
        received_at_utc=now,
        raw={},
    )


class _CountingStubBroker:
    """Minimal EtradeClient stub. Counts calls to get_quote and runs the
    supplied handler — lets each test simulate latency, success, or
    failure without dragging in unittest.mock or httpx.MockTransport."""

    def __init__(
        self, quote_handler: Callable[[str], Awaitable[Quote]]
    ) -> None:
        self._handler = quote_handler
        self.call_count = 0

    async def get_quote(self, symbol: str) -> Quote:
        self.call_count += 1
        return await self._handler(symbol)


@pytest.mark.asyncio
async def test_single_flight_dedup_concurrent_requests_share_one_fetch() -> None:
    """5 concurrent get_quote('AAPL') calls hit the broker EXACTLY ONCE.

    Regression guard: if a maintainer moves the lock release point or
    drops the inflight Future indirection, this test fails by counting
    >1 broker calls."""
    test_quote = _make_quote("AAPL")

    async def slow_success(symbol: str) -> Quote:
        # Sleep represents network latency. During this window, the
        # other 4 callers should queue on the in-flight future, NOT
        # become parallel leaders.
        await asyncio.sleep(0.05)
        return test_quote

    broker = _CountingStubBroker(slow_success)
    service = EtradeMarketDataService(
        broker=broker,  # type: ignore[arg-type]
        max_quote_age_seconds=5.0,
    )

    results = await asyncio.gather(
        *[service.get_quote("AAPL") for _ in range(5)]
    )

    assert broker.call_count == 1, (
        f"single-flight de-dup broken: broker called {broker.call_count} "
        f"times for 5 concurrent requests (expected 1)"
    )
    assert len(results) == 5
    assert all(q is test_quote for q in results), (
        "followers must receive the same quote object the leader fetched"
    )


@pytest.mark.asyncio
async def test_single_flight_propagates_leader_failure_to_all_waiters() -> None:
    """If the broker's single fetch raises 429 (rate limit), all 5 waiting
    tasks receive a MarketDataError.

    Regression guard: if a maintainer skips set_exception on the failure
    path, followers hang forever. pytest-asyncio's default timeout would
    catch a hang eventually, but explicitly asserting the exception type
    on every waiter catches the more insidious "swallowed exception" bug
    where followers see None instead of an error."""

    async def slow_failure(symbol: str) -> Quote:
        await asyncio.sleep(0.05)
        raise EtradeRateLimited(
            f"429 from /v1/market/quote/{symbol}.json after 4 attempts"
        )

    broker = _CountingStubBroker(slow_failure)
    service = EtradeMarketDataService(
        broker=broker,  # type: ignore[arg-type]
        max_quote_age_seconds=5.0,
    )

    results = await asyncio.gather(
        *[service.get_quote("AAPL") for _ in range(5)],
        return_exceptions=True,
    )

    assert broker.call_count == 1, (
        f"failed leader still de-duped: broker called {broker.call_count} "
        f"times (expected 1)"
    )
    assert len(results) == 5
    for i, r in enumerate(results):
        assert isinstance(r, MarketDataError), (
            f"task {i}: expected MarketDataError, got "
            f"{type(r).__name__}: {r}"
        )
        assert "rate_limited" in str(r), (
            f"task {i}: MarketDataError should mention rate_limited; "
            f"got {r!r}"
        )
