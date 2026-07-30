"""Retry behavior on 429 — both successful recovery and exhaustion."""
from __future__ import annotations

from decimal import Decimal

import httpx
import pytest

from app.core.config import Settings
from app.services.etrade_client import EtradeClient, EtradeRateLimited


_QUOTE_BODY = {
    "QuoteResponse": {
        "QuoteData": [
            {
                "All": {
                    "bid": "150.10",
                    "ask": "150.12",
                    "lastTrade": "150.11",
                    "dateTimeUTC": 1714750000,
                }
            }
        ]
    }
}


@pytest.fixture
def settings() -> Settings:
    return Settings(
        ETRADE_CONSUMER_KEY="dummy_key",
        ETRADE_CONSUMER_SECRET="dummy_secret",
        ETRADE_ACCESS_TOKEN="dummy_access_token",
        ETRADE_ACCESS_SECRET="dummy_access_secret",
        ETRADE_ACCOUNT_ID_KEY="dummy_account_id_key",
        IS_SANDBOX_MODE=True,
        DATABASE_URL="sqlite+aiosqlite:///:memory:",
    )


@pytest.mark.asyncio
async def test_get_quote_retries_on_429_then_succeeds(settings: Settings) -> None:
    """First call returns 429 with Retry-After=0.01; second call returns 200."""
    calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        if len(calls) == 1:
            return httpx.Response(429, headers={"Retry-After": "0.01"})
        return httpx.Response(200, json=_QUOTE_BODY)

    async with EtradeClient(
        settings=settings,
        max_retries=2,
        transport=httpx.MockTransport(handler),
    ) as client:
        quote = await client.get_quote("AAPL")

    assert len(calls) == 2  # one 429, one success
    assert quote.symbol == "AAPL"
    assert quote.bid_usd == Decimal("150.10")


@pytest.mark.asyncio
async def test_get_quote_raises_after_repeated_429s(settings: Settings) -> None:
    """Persistent 429 should raise EtradeRateLimited after max_retries."""
    calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(429, headers={"Retry-After": "0.01"})

    async with EtradeClient(
        settings=settings,
        max_retries=2,
        transport=httpx.MockTransport(handler),
    ) as client:
        with pytest.raises(EtradeRateLimited):
            await client.get_quote("AAPL")

    assert len(calls) == 3  # initial + 2 retries
