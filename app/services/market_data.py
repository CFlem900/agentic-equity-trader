"""
MarketDataService — cached, vintage-verified, single-flight quote fetcher.

Why this layer exists
---------------------
Strategies need quotes; multiple strategies may evaluate the same ticker
on the same cycle; broker rate limits (E*TRADE allows ~7 calls/sec
unauthenticated, more with credentials) make naive per-strategy fetching
both wasteful and risky.

This service sits between strategies and the broker. It provides:

  1. A short TTL cache (default 5 s) — repeated calls for the same symbol
     within the window return the cached quote without hitting the broker.

  2. Single-flight semantics — concurrent callers asking for the same
     ticker share one in-flight broker call rather than dogpile-fetching.
     Implemented with an asyncio.Future per symbol: the first caller
     becomes the "leader" and runs the broker call; subsequent callers
     ("followers") await the leader's future. Failures propagate to all
     waiters; cancellation propagates too.

  3. Vintage verification — Section 8.7 of the build briefing: log a
     WARNING (exactly once per symbol) when E*TRADE returns DELAYED data,
     so operators see the alpha-bleed condition without log spam.

  4. Error mapping — broker-side failures (404 symbol-not-found, 429 rate
     limit, network errors, retry-exhausted 5xx) bubble up as
     MarketDataError. The AutoTrader cascade catches generic exceptions
     during per-candidate processing and routes them to processing_error.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from decimal import Decimal
from typing import Protocol, runtime_checkable

import httpx

from app.services.broker_protocol import Bar, Quote
from app.services.etrade_client import (
    EtradeClient,
    EtradeClientError,
    EtradeRateLimited,
)


_QUOTE_STATUS_DELAYED = "DELAYED"


class MarketDataError(Exception):
    """Raised by MarketDataService on data-pipeline failures: 404 (symbol
    not found), 429 (rate limit), broker network/parse failures.

    AutoTrader's cascade catches generic exceptions during per-candidate
    processing and routes them to `processing_error` — this exception
    therefore does NOT need any special handling at the cascade level."""


@runtime_checkable
class MarketDataInterface(Protocol):
    """Abstract market-data contract. Strategies depend on this Protocol,
    not on EtradeMarketDataService directly — keeps replay/backtest
    drivers swappable."""

    async def get_quote(self, symbol: str) -> Quote: ...

    async def get_bars(
        self,
        symbol: str,
        timeframe: str,
        lookback: int,
    ) -> list[Bar]: ...


class EtradeMarketDataService:
    """E*TRADE-backed MarketDataInterface implementation.

    Wraps an EtradeClient with a TTL cache and single-flight de-dup.
    Construct with an active EtradeClient (already entered as async
    context) and a max_quote_age_seconds (default 5 s).
    """

    def __init__(
        self,
        *,
        broker: EtradeClient,
        max_quote_age_seconds: float = 5.0,
        logger: logging.Logger | None = None,
    ) -> None:
        self._broker = broker
        self._max_age = max_quote_age_seconds
        self._log = logger or logging.getLogger(__name__)
        # All cache + in-flight mutations happen under self._lock.
        self._cache: dict[str, Quote] = {}
        self._inflight: dict[str, asyncio.Future[Quote]] = {}
        self._lock = asyncio.Lock()
        # Symbols we've already warned about for DELAYED data — the set
        # lives for the process lifetime so we warn ONCE per symbol per
        # boot. Section 8.7.
        self._delayed_warned: set[str] = set()

    async def get_quote(self, symbol: str) -> Quote:
        """Cache-first, single-flight quote fetch.

        Behavior:
          - Cache hit (fresh quote): returned immediately. No broker call.
          - Cache miss + no in-flight: this caller becomes the leader,
            fetches from broker, caches, fulfills the future.
          - Cache miss + in-flight: this caller is a follower, awaits the
            leader's future. Shares its result (or its exception).
        """
        async with self._lock:
            cached = self._cache.get(symbol)
            if cached is not None and self._is_fresh(cached):
                return cached

            existing = self._inflight.get(symbol)
            if existing is not None:
                future_to_await = existing
                is_leader = False
            else:
                # asyncio.get_running_loop().create_future() is the
                # supported way to create a Future bound to this loop.
                future_to_await = (
                    asyncio.get_running_loop().create_future()
                )
                self._inflight[symbol] = future_to_await
                is_leader = True

        if not is_leader:
            # Follower: lock released; await the leader. The leader
            # propagates set_result OR set_exception to us.
            return await future_to_await

        # Leader: fetch + verify, propagate result/exception to followers,
        # ALWAYS clear the in-flight slot so a later caller can re-fetch.
        try:
            quote = await self._fetch_and_verify(symbol)
        except BaseException as exc:
            # Crucial: even on cancellation, fulfill the future so
            # followers don't hang. BaseException catches CancelledError.
            if not future_to_await.done():
                future_to_await.set_exception(exc)
            async with self._lock:
                self._inflight.pop(symbol, None)
            raise

        async with self._lock:
            self._cache[symbol] = quote
            self._inflight.pop(symbol, None)
        if not future_to_await.done():
            future_to_await.set_result(quote)
        return quote

    # ── Internals ────────────────────────────────────────────────────
    def _is_fresh(self, quote: Quote) -> bool:
        age_seconds = (
            datetime.now(tz=timezone.utc) - quote.received_at_utc
        ).total_seconds()
        return age_seconds < self._max_age

    async def _fetch_and_verify(self, symbol: str) -> Quote:
        try:
            quote = await self._broker.get_quote(symbol)
        except EtradeRateLimited as exc:
            # 429 after retries are exhausted.
            raise MarketDataError(
                f"rate_limited symbol={symbol}"
            ) from exc
        except EtradeClientError as exc:
            # Includes 404 (symbol not found), 5xx-after-retries, network
            # failures, JSON parse failures. All surfaced uniformly so the
            # cascade routes them to processing_error.
            raise MarketDataError(
                f"broker_error symbol={symbol}: {exc}"
            ) from exc

        self._check_vintage(quote)
        return quote

    def _check_vintage(self, quote: Quote) -> None:
        """Section 8.7 — warn once per symbol when DELAYED data is served.
        Strategies bleed alpha on 15-minute delayed quotes; we want
        operators to see the condition without flooding the log on every
        cycle. The warned-set lives for the process lifetime; a restart
        or re-deploy resets the budget."""
        if quote.quote_status != _QUOTE_STATUS_DELAYED:
            return
        if quote.symbol in self._delayed_warned:
            return
        self._delayed_warned.add(quote.symbol)
        self._log.warning(
            "marketdata_delayed_quote symbol=%s quote_status=%s "
            "section_8_7_alpha_bleed_warning",
            quote.symbol, quote.quote_status,
        )

    async def get_bars(
        self, symbol: str, timeframe: str, lookback: int,
    ) -> list[Bar]:
        """Historical OHLCV bars are NOT YET WIRED against E*TRADE's
        `/market/quote/historical` endpoint. Strategies that need bars
        in Phase 1 should construct a YahooMarketDataService directly.
        Surfaced as MarketDataError so the cascade routes the failure
        to `processing_error` (data-quality drop, counter-only)."""
        raise MarketDataError(
            "etrade_bars_not_implemented — use YahooMarketDataService "
            f"for OHLCV bars. symbol={symbol} timeframe={timeframe} "
            f"lookback={lookback}"
        )


# ──────────────────────────────────────────────────────────────────────────
# Yahoo-Finance-backed MarketDataInterface implementation
# ──────────────────────────────────────────────────────────────────────────
# Yahoo's v8 chart endpoint exposes both current-snapshot meta (used by
# get_quote) AND timestamp/OHLCV arrays (used by get_bars). One endpoint
# powers both methods — same URL, different query params.
_YAHOO_BASE_URL = "https://query1.finance.yahoo.com/v8/finance/chart"

# Mapping timeframe → range. The user-facing `lookback` is a bar count;
# Yahoo only accepts a `range` parameter, so we pick a range large enough
# to cover typical lookbacks for each timeframe. If a caller asks for a
# lookback that exceeds what the range returns, we raise — fail-closed.
#
# Yahoo's valid intervals (https://query1.finance.yahoo.com/v8/finance/chart):
#   1m, 2m, 5m, 15m, 30m, 60m, 90m, 1h, 1d, 5d, 1wk, 1mo, 3mo
# Valid ranges:
#   1d, 5d, 1mo, 3mo, 6mo, 1y, 2y, 5y, 10y, ytd, max
# Intra-day intervals (1m, 2m) only return data for the last few days;
# longer histories require coarser intervals.
_TIMEFRAME_TO_RANGE: dict[str, str] = {
    "1m":  "1d",
    "2m":  "5d",
    "5m":  "60d",
    "15m": "1mo",
    "30m": "1mo",
    "60m": "3mo",
    "90m": "3mo",
    "1h":  "3mo",
    "1d":  "1y",
    "5d":  "5y",
    "1wk": "5y",
    "1mo": "max",
    "3mo": "max",
}


class YahooMarketDataService:
    """MarketDataInterface backed by Yahoo Finance's v8 chart endpoint.

    Provides BOTH `get_quote` (last/bid/ask synthesized from
    `regularMarketPrice`) AND `get_bars` (historical OHLCV) from a
    single endpoint. Self-contained: owns its own httpx.AsyncClient
    and uses async-context-manager lifecycle, independent of any
    broker:

        async with YahooMarketDataService() as md:
            quote = await md.get_quote("SPY")
            bars  = await md.get_bars("SPY", "1d", 60)

    Strategies that need OHLCV features (ML, MA crossovers, ATR-based
    sizing) should depend on this concrete class until E*TRADE's
    historical-bars endpoint is wired into EtradeMarketDataService.

    Duplication note
    ----------------
    The Yahoo-chart parsing logic in `get_quote` is intentionally
    duplicated from PaperBroker._fetch_quote. Both targets call the
    same endpoint but raise different exception types (MarketDataError
    vs PaperBrokerError) so the cascade routes failures to the right
    handler. A future story should extract `_yahoo_chart.py` shared
    helpers; for Phase 1 the duplication is acknowledged as deliberate.

    No caching
    ----------
    Unlike EtradeMarketDataService, this implementation does NOT cache
    or single-flight. Yahoo's rate limit is lenient enough that ML
    strategies fetching bars on a 60s cascade cadence don't need it.
    A cache layer can be added in a follow-up if bar-fetch frequency
    grows.
    """

    def __init__(
        self,
        *,
        http_timeout_seconds: float = 10.0,
        logger: logging.Logger | None = None,
    ) -> None:
        self._http_timeout_seconds = http_timeout_seconds
        self._log = logger or logging.getLogger(__name__)
        self._client: httpx.AsyncClient | None = None

    # ── Lifecycle ────────────────────────────────────────────────────────
    async def __aenter__(self) -> "YahooMarketDataService":
        self._client = httpx.AsyncClient(
            timeout=self._http_timeout_seconds,
            headers={
                # Yahoo blocks the default httpx UA with 429 under load.
                "User-Agent": (
                    "Mozilla/5.0 (YahooMarketDataService; "
                    "ETrader-AutoTrader market-data client)"
                ),
            },
        )
        self._log.info("yahoo_market_data_started")
        return self

    async def __aexit__(self, *_exc) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None
        self._log.info("yahoo_market_data_stopped")

    # ── get_quote ────────────────────────────────────────────────────────
    async def get_quote(self, symbol: str) -> Quote:
        """Current-snapshot quote: last from `regularMarketPrice`,
        bid/ask synthesized as last ± 1 bp (Yahoo's chart endpoint
        does not expose real top-of-book). quote_status="YAHOO_CHART"
        makes the provenance explicit."""
        if self._client is None:
            raise MarketDataError(
                "yahoo_get_quote called before __aenter__"
            )
        payload = await self._yahoo_chart_get(
            symbol, interval="1m", range_="1d",
        )
        meta = payload["chart"]["result"][0].get("meta") or {}
        last = meta.get("regularMarketPrice")
        if last is None or float(last) <= 0:
            raise MarketDataError(
                f"yahoo_chart_missing_price symbol={symbol}"
            )
        last_usd = Decimal(str(last))
        # 1 bp each side — same synthetic-spread convention as PaperBroker.
        half_spread = last_usd * Decimal("0.0001")
        market_time_epoch = meta.get("regularMarketTime")
        quote_time = (
            datetime.fromtimestamp(float(market_time_epoch), tz=timezone.utc)
            if market_time_epoch is not None
            else datetime.now(tz=timezone.utc)
        )
        return Quote(
            symbol=symbol,
            bid_usd=last_usd - half_spread,
            ask_usd=last_usd + half_spread,
            last_usd=last_usd,
            volume=int(meta.get("regularMarketVolume") or 0),
            quote_status="YAHOO_CHART",
            quote_time_utc=quote_time,
            received_at_utc=datetime.now(tz=timezone.utc),
            raw=payload,
        )

    # ── get_bars ─────────────────────────────────────────────────────────
    async def get_bars(
        self, symbol: str, timeframe: str, lookback: int,
    ) -> list[Bar]:
        """Fetch historical OHLCV bars for `symbol` at `timeframe`,
        returning the most recent `lookback` complete bars (those with
        all of open/high/low/close/volume present — Yahoo emits None
        for thin-trading bars during low-volume sessions).

        Fail-closed cases (all raise MarketDataError so the cascade
        routes them to processing_error / WARNING):
          - timeframe is not in the supported set
          - lookback < 1
          - Yahoo HTTP failure (network, 4xx, 5xx)
          - Yahoo error envelope (`chart.error`)
          - Empty results
          - Yahoo returned FEWER complete bars than requested
            (an ML feature pipeline silently training on truncated
            history is exactly the failure mode this guard exists to
            prevent).
        """
        if self._client is None:
            raise MarketDataError(
                "yahoo_get_bars called before __aenter__"
            )
        if lookback < 1:
            raise MarketDataError(
                f"yahoo_get_bars_invalid_lookback lookback={lookback}"
            )
        if timeframe not in _TIMEFRAME_TO_RANGE:
            raise MarketDataError(
                f"yahoo_get_bars_unsupported_timeframe "
                f"timeframe={timeframe} "
                f"supported={sorted(_TIMEFRAME_TO_RANGE)}"
            )
        range_param = _TIMEFRAME_TO_RANGE[timeframe]

        payload = await self._yahoo_chart_get(
            symbol, interval=timeframe, range_=range_param,
        )
        result = payload["chart"]["result"][0]
        timestamps = result.get("timestamp") or []
        indicators = result.get("indicators") or {}
        quote_arrays = (indicators.get("quote") or [{}])[0]
        opens   = quote_arrays.get("open")   or []
        highs   = quote_arrays.get("high")   or []
        lows    = quote_arrays.get("low")    or []
        closes  = quote_arrays.get("close")  or []
        volumes = quote_arrays.get("volume") or []

        # Yahoo returns parallel arrays of the same length; some bars
        # have None entries during thin-trading periods. Skip any bar
        # missing ANY OHLCV field — a partial bar is worse than no bar.
        bars: list[Bar] = []
        for ts, o, h, l, c, v in zip(
            timestamps, opens, highs, lows, closes, volumes,
        ):
            if None in (ts, o, h, l, c, v):
                continue
            bars.append(Bar(
                timestamp_utc=datetime.fromtimestamp(
                    float(ts), tz=timezone.utc,
                ),
                open=Decimal(str(o)),
                high=Decimal(str(h)),
                low=Decimal(str(l)),
                close=Decimal(str(c)),
                volume=int(v),
            ))

        if len(bars) < lookback:
            # Fail-closed: callers that asked for N bars must not
            # silently receive fewer. An ML feature pipeline training
            # on truncated history would corrupt every downstream
            # signal without an obvious failure mode.
            raise MarketDataError(
                f"yahoo_get_bars_insufficient symbol={symbol} "
                f"timeframe={timeframe} requested={lookback} "
                f"returned={len(bars)} range={range_param}"
            )

        # Most-recent N bars. Yahoo's arrays are already chronological
        # (oldest first), so slice from the tail.
        return bars[-lookback:]

    # ── Internals ────────────────────────────────────────────────────────
    async def _yahoo_chart_get(
        self, symbol: str, *, interval: str, range_: str,
    ) -> dict:
        """Single GET against Yahoo's chart endpoint with response
        envelope validation. Returns the parsed JSON payload; raises
        MarketDataError on any failure path (network, HTTP error,
        Yahoo error envelope, empty result)."""
        assert self._client is not None  # checked by callers
        url = f"{_YAHOO_BASE_URL}/{symbol}"
        params = {"interval": interval, "range": range_}
        try:
            response = await self._client.get(url, params=params)
            response.raise_for_status()
            payload = response.json()
        except httpx.HTTPError as e:
            raise MarketDataError(
                f"yahoo_chart_request_failed symbol={symbol} "
                f"interval={interval} range={range_} error={e!r}"
            ) from e

        chart = payload.get("chart") or {}
        if chart.get("error"):
            raise MarketDataError(
                f"yahoo_chart_error symbol={symbol} "
                f"error={chart['error']!r}"
            )
        results = chart.get("result") or []
        if not results:
            raise MarketDataError(
                f"yahoo_chart_empty_result symbol={symbol}"
            )
        return payload
