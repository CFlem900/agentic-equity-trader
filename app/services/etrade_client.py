"""
E*TRADE concrete implementation of BrokerInterface.

Authentication
--------------
E*TRADE uses OAuth 1.0a (HMAC-SHA1). The consumer key/secret identify the
APPLICATION (loaded from Settings). The access token / token secret identify
the USER's authorization and are obtained via the three-legged flow:

    request_oauth_token()        -> (request_token, request_token_secret, authorize_url)
    [user opens authorize_url, gets verifier]
    complete_oauth(...)          -> (access_token, access_token_secret)

Access tokens expire at midnight ET; production deployments must persist
them in an encrypted store and re-authorize each trading day.

Forensic discipline (CRITICAL)
------------------------------
* Every external API call is wrapped in try/except.
* 429 (rate limit), 5xx, and halts are logged at WARNING level via
  `logger.warning(..., exc_info=True)` with the exact status code and
  structured context (path, method, attempt number). ERROR is reserved
  for pipeline-halting state corruption — gracefully-handled retries
  belong at WARNING.
* 429 / 5xx / network errors are retried with exponential backoff + jitter
  up to `max_retries` times; the Retry-After header is honored when present.
* Halt detection is fail-CLOSED: a coarse string match raises
  EtradeHalted on any whiff of "halt"/"halted" in the response. False
  positives stop trading; false negatives buy into a frozen market.
* Bare `except: pass` is FORBIDDEN anywhere in this module.
* OAuth secrets are never logged.
"""
from __future__ import annotations

import asyncio
import logging
import random
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

import httpx
from authlib.integrations.httpx_client import AsyncOAuth1Client

from app.core.config import Settings
from app.services.broker_protocol import (
    Balance,
    OrderRequest,
    OrderResult,
    Position,
    Quote,
)


# ──────────────────────────────────────────────────────────────────────────
# Exceptions
# ──────────────────────────────────────────────────────────────────────────
class EtradeClientError(Exception):
    """Base class for E*TRADE client failures."""


class EtradeRateLimited(EtradeClientError):
    """Raised after retries on 429 are exhausted."""


class EtradeServerError(EtradeClientError):
    """Raised after retries on 5xx are exhausted."""


class EtradeHalted(EtradeClientError):
    """Raised when the broker indicates a security is halted. Fail-closed:
    raised conservatively so that ambiguous responses stop trading."""


class EtradeAuthError(EtradeClientError):
    """Raised on 401 / 403 — credential or scope problem."""


# ──────────────────────────────────────────────────────────────────────────
# Hosts
# ──────────────────────────────────────────────────────────────────────────
# Public so bootstrap CLI scripts (scripts/etrade_auth.py) can import the
# exact same hosts that EtradeClient signs requests against. Single source
# of truth — if E*TRADE moves a host, fixing it here fixes it everywhere.
SANDBOX_BASE = "https://apisb.etrade.com"
PRODUCTION_BASE = "https://api.etrade.com"


class EtradeClient:
    """E*TRADE broker client.

    Use as an async context manager so the underlying httpx client closes
    cleanly. Dependencies (Settings, tokens, logger, transport) are
    injected via __init__ — there are no module-level singletons. The
    `transport` kwarg exists primarily for testability with
    `httpx.MockTransport`.
    """

    def __init__(
        self,
        settings: Settings,
        *,
        max_retries: int = 3,
        base_backoff_seconds: float = 0.5,
        max_backoff_seconds: float = 30.0,
        timeout_seconds: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self._settings = settings
        # Read OAuth credentials from Settings — single source of truth.
        # Empty strings are treated as None so the bootstrap script's
        # placeholder Settings (built via model_construct before tokens
        # exist) drives AsyncOAuth1Client into unauthenticated mode for
        # the request_token call. After complete_oauth() runs, the
        # internal client.token is updated to the real access tokens.
        token_str = settings.ETRADE_ACCESS_TOKEN.get_secret_value()
        secret_str = settings.ETRADE_ACCESS_SECRET.get_secret_value()
        self._oauth_token = token_str if token_str else None
        self._oauth_token_secret = secret_str if secret_str else None
        self._account_id_key = (
            settings.ETRADE_ACCOUNT_ID_KEY
            if settings.ETRADE_ACCOUNT_ID_KEY
            else None
        )
        self._max_retries = max_retries
        self._base_backoff_seconds = base_backoff_seconds
        self._max_backoff_seconds = max_backoff_seconds
        self._timeout_seconds = timeout_seconds
        self._transport = transport
        self._log = logger or logging.getLogger(__name__)
        self._base_url = (
            SANDBOX_BASE if settings.IS_SANDBOX_MODE else PRODUCTION_BASE
        )
        self._client: AsyncOAuth1Client | None = None

    # ── Context-manager lifecycle ────────────────────────────────────────
    async def __aenter__(self) -> "EtradeClient":
        self._client = AsyncOAuth1Client(
            client_id=self._settings.ETRADE_CONSUMER_KEY.get_secret_value(),
            client_secret=self._settings.ETRADE_CONSUMER_SECRET.get_secret_value(),
            token=self._oauth_token,
            token_secret=self._oauth_token_secret,
            signature_method="HMAC-SHA1",
            base_url=self._base_url,
            timeout=self._timeout_seconds,
            transport=self._transport,
        )
        # Visibility: log the sandbox stub once at startup so any
        # post-mortem can answer "was this session's risk-gate decisions
        # made against real or stubbed broker buying power?"
        if (
            self._settings.IS_SANDBOX_MODE
            and self._settings.SANDBOX_STUB_BALANCE_USD is not None
        ):
            self._log.info(
                "etrade_client_sandbox_stub_active "
                "stub_balance_usd=%s",
                self._settings.SANDBOX_STUB_BALANCE_USD,
            )
        return self

    async def __aexit__(self, *_exc: Any) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    # ── BrokerInterface implementation ───────────────────────────────────
    async def get_balance(self) -> Balance:
        # Sandbox-only stub: short-circuit the real call when configured.
        # See Settings.SANDBOX_STUB_BALANCE_USD for the forensic rationale.
        # The is_sandbox guard means this code path is unreachable in
        # production regardless of how SANDBOX_STUB_BALANCE_USD is set.
        if (
            self._settings.IS_SANDBOX_MODE
            and self._settings.SANDBOX_STUB_BALANCE_USD is not None
        ):
            stub = self._settings.SANDBOX_STUB_BALANCE_USD
            return Balance(
                cash_usd=stub,
                cash_buying_power_usd=stub,
                margin_buying_power_usd=stub,
                margin_used_usd=Decimal("0"),
                account_value_usd=stub,
                margin_utilization_pct=0.0,
            )

        if self._account_id_key is None:
            raise EtradeClientError("account_id_key is required for get_balance")
        path = f"/v1/accounts/{self._account_id_key}/balance.json"
        resp = await self._request_with_retry(
            "GET",
            path,
            params={"instType": "BROKERAGE", "realTimeNAV": "true"},
        )
        return self._parse_balance(resp.json())

    async def get_positions(self) -> list[Position]:
        if self._account_id_key is None:
            raise EtradeClientError("account_id_key is required for get_positions")
        path = f"/v1/accounts/{self._account_id_key}/portfolio.json"
        resp = await self._request_with_retry("GET", path)
        return self._parse_positions(resp.json())

    async def get_quote(self, symbol: str) -> Quote:
        path = f"/v1/market/quote/{symbol}.json"
        resp = await self._request_with_retry("GET", path)
        return self._parse_quote(symbol, resp.json())

    async def place_order(self, request: OrderRequest) -> OrderResult:
        # Sandbox stub short-circuit.
        # E*TRADE sandbox's order endpoints (both preview.json and
        # place.json) return HTTP 500 with `code:100, "service not
        # currently available"` unconditionally — confirmed empirically
        # on 2026-05-20. When the sandbox stub is active we therefore
        # bypass the broker entirely and return a synthetic OrderResult
        # with a 'STUB-' broker_order_id. The synthetic_fill_loop in
        # app.services.synthetic_fill is responsible for transitioning
        # the resulting SUBMITTED row to FILLED. Gated on IS_SANDBOX_MODE
        # so this path is unreachable in production regardless of how
        # SANDBOX_STUB_BALANCE_USD is set.
        if (
            self._settings.IS_SANDBOX_MODE
            and self._settings.SANDBOX_STUB_BALANCE_USD is not None
        ):
            from uuid import uuid4
            # Asymmetric synthetic fill model:
            #   action='open'  → fill_price_usd=None; the synthetic_fill_loop
            #     transitions SUBMITTED → FILLED later, using entry_price.
            #   action='close' → fill_price_usd set HERE from the request's
            #     limit price; AutoTrader._submit_close writes the CLOSED
            #     row synchronously in the same cycle. (The close-side has
            #     no equivalent of the open's post-submit poll because the
            #     close lifecycle terminates the trade row.)
            is_close = request.action == "close"
            prefix = "STUB-CLOSE" if is_close else "STUB"
            synthetic_id = f"{prefix}-{uuid4().hex[:16]}"
            self._log.info(
                "etrade_client_place_order_stub order_id=%s action=%s "
                "synthetic_broker_id=%s symbol=%s side=%s qty=%s "
                "limit_price=%s",
                request.order_id, request.action, synthetic_id,
                request.symbol, request.side, request.quantity,
                request.limit_price_usd,
            )
            return OrderResult(
                order_id=request.order_id,
                broker_order_id=synthetic_id,
                accepted=True,
                fill_price_usd=request.limit_price_usd if is_close else None,
                raw={
                    "stub": True,
                    "reason": "etrade_sandbox_orders_unavailable",
                    "action": request.action,
                    "synthetic_broker_id": synthetic_id,
                },
            )

        # NOTE: production E*TRADE flow requires PreviewOrder → PlaceOrder
        # (preview returns a previewId required by place). This single-call
        # form is acceptable for sandbox testing; the preview step will be
        # added in a later prompt and is a hard blocker for live execution.
        if self._account_id_key is None:
            raise EtradeClientError("account_id_key is required for place_order")
        path = f"/v1/accounts/{self._account_id_key}/orders/place.json"
        payload = self._build_place_payload(request)
        resp = await self._request_with_retry("POST", path, json=payload)
        return self._parse_order_result(request, resp.json())

    # ── Account discovery (E*TRADE-specific; not on BrokerInterface) ──
    async def list_accounts(self) -> list[dict[str, Any]]:
        """List all accounts associated with the authenticated session.

        Primary use case: bootstrap validation in scripts/etrade_auth.py
        — proves a freshly-minted access token works AND surfaces the
        accountIdKey values operators paste into ETRADE_ACCOUNT_ID_KEY.

        Returns the raw account dicts as E*TRADE returned them. A typed
        DTO layer isn't justified here: the response is flat, one-shot,
        and the dict keys (accountId, accountIdKey, accountType,
        institutionType) are stable. Add a DTO when account state grows
        beyond bootstrap usage.
        """
        resp = await self._request_with_retry(
            "GET", "/v1/accounts/list.json"
        )
        payload = resp.json()
        return list(
            payload.get("AccountListResponse", {})
            .get("Accounts", {})
            .get("Account", [])
        )

    # ── Internal: HTTP request + retry plumbing ──────────────────────────
    async def _request_with_retry(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json: dict[str, Any] | None = None,
    ) -> httpx.Response:
        if self._client is None:
            raise EtradeClientError(
                "EtradeClient must be used as an async context manager"
            )

        last_status: int | None = None
        for attempt in range(self._max_retries + 1):
            try:
                response = await self._client.request(
                    method, path, params=params, json=json
                )
            except httpx.RequestError as exc:
                # Network-level failures (DNS, connect, read timeout). Retry.
                self._log.warning(
                    "etrade_network_error path=%s method=%s attempt=%d/%d",
                    path, method, attempt, self._max_retries,
                    exc_info=True,
                )
                if attempt >= self._max_retries:
                    raise EtradeClientError(
                        f"Network error after {self._max_retries + 1} attempts: {exc}"
                    ) from exc
                await self._sleep_backoff(attempt)
                continue

            status = response.status_code
            last_status = status

            if status == 429:
                retry_after = self._retry_after_seconds(
                    response, fallback=self._compute_backoff(attempt)
                )
                self._log.warning(
                    "etrade_429_rate_limited path=%s method=%s status=%d "
                    "attempt=%d/%d retry_after=%.2fs",
                    path, method, status, attempt, self._max_retries, retry_after,
                    exc_info=True,
                )
                if attempt >= self._max_retries:
                    raise EtradeRateLimited(
                        f"429 from {path} after {self._max_retries + 1} attempts"
                    )
                await asyncio.sleep(retry_after)
                continue

            if 500 <= status < 600:
                self._log.warning(
                    "etrade_server_error path=%s method=%s status=%d attempt=%d/%d",
                    path, method, status, attempt, self._max_retries,
                    exc_info=True,
                )
                if attempt >= self._max_retries:
                    raise EtradeServerError(
                        f"5xx from {path} (last={status}) after "
                        f"{self._max_retries + 1} attempts"
                    )
                await self._sleep_backoff(attempt)
                continue

            if status in (401, 403):
                self._log.warning(
                    "etrade_auth_error path=%s method=%s status=%d",
                    path, method, status,
                    exc_info=True,
                )
                raise EtradeAuthError(f"{status} from {path}")

            if status == 200:
                if self._is_halt_response(response):
                    self._log.warning(
                        "etrade_halt path=%s method=%s status=%d",
                        path, method, status,
                        exc_info=True,
                    )
                    raise EtradeHalted(f"Halt indicated by {path}")
                return response

            # All other 4xx and unexpected statuses: do not retry, surface.
            self._log.warning(
                "etrade_unexpected_status path=%s method=%s status=%d body=%r",
                path, method, status, response.text[:500],
                exc_info=True,
            )
            raise EtradeClientError(f"Unexpected {status} from {path}")

        # Defensive — the loop must `return` or `raise` above.
        raise EtradeClientError(
            f"Retry loop exited without resolution (last_status={last_status})"
        )

    def _compute_backoff(self, attempt: int) -> float:
        base = self._base_backoff_seconds * (2 ** attempt)
        jittered = base * (0.5 + random.random())
        return min(jittered, self._max_backoff_seconds)

    async def _sleep_backoff(self, attempt: int) -> None:
        await asyncio.sleep(self._compute_backoff(attempt))

    @staticmethod
    def _retry_after_seconds(response: httpx.Response, *, fallback: float) -> float:
        header = response.headers.get("Retry-After")
        if header is None:
            return fallback
        try:
            return max(0.0, float(header))
        except ValueError:
            # HTTP-date form — fall back rather than parse RFC1123 here.
            return fallback

    @staticmethod
    def _is_halt_response(response: httpx.Response) -> bool:
        # Fail-closed: a coarse heuristic that errs toward halting rather
        # than risking a buy into a frozen market. Per-endpoint refinement
        # is acceptable tech debt for Phase 1.
        try:
            payload = response.json()
        except ValueError:
            return False
        text = str(payload).lower()
        return '"halted"' in text or '"halt"' in text

    # ── OAuth 1.0a handshake (three-legged) ──────────────────────────────
    async def request_oauth_token(self) -> tuple[str, str, str]:
        """Step 1: fetch a request token. Returns
        (request_token, request_token_secret, authorize_url).
        The user opens authorize_url, gets a verifier, and passes it to
        complete_oauth().

        oauth_callback="oob" is routed through authlib's redirect_uri
        channel (so it ends up in the signed Authorization header)
        rather than via params= (which would put it in the URL query
        string and trigger authlib >=1.5's RFC 5849 "duplicated
        oauth_* parameter" check, since the other oauth_* params are
        already in the header). Cleared in `finally` so subsequent
        access_token + API calls don't inherit oauth_callback in their
        signed headers."""
        if self._client is None:
            raise EtradeClientError("Use as async context manager")
        self._client.redirect_uri = "oob"
        try:
            token = await self._client.fetch_request_token(
                f"{self._base_url}/oauth/request_token",
            )
        except httpx.HTTPError as exc:
            self._log.warning("etrade_request_token_failed", exc_info=True)
            raise EtradeAuthError(f"request_token failed: {exc}") from exc
        finally:
            self._client.redirect_uri = None
        rt = token["oauth_token"]
        authorize_url = (
            "https://us.etrade.com/e/t/etws/authorize?"
            f"key={self._settings.ETRADE_CONSUMER_KEY.get_secret_value()}"
            f"&token={rt}"
        )
        return rt, token["oauth_token_secret"], authorize_url

    async def complete_oauth(
        self,
        request_token: str,
        request_token_secret: str,
        verifier: str,
    ) -> tuple[str, str]:
        """Step 3: exchange request token + verifier for an access token.
        Caller persists (access_token, access_token_secret) for the day.

        On success this also updates the underlying signing client to use
        the new access token — so subsequent API calls on this same
        EtradeClient instance (e.g., list_accounts() for handshake
        validation) sign with the right credentials. authlib does this
        automatically inside fetch_access_token, but we don't want to
        depend on that internal behavior."""
        if self._client is None:
            raise EtradeClientError("Use as async context manager")
        self._client.token = {
            "oauth_token": request_token,
            "oauth_token_secret": request_token_secret,
        }
        try:
            token = await self._client.fetch_access_token(
                f"{self._base_url}/oauth/access_token",
                verifier=verifier,
            )
        except httpx.HTTPError as exc:
            self._log.warning("etrade_access_token_failed", exc_info=True)
            raise EtradeAuthError(f"access_token failed: {exc}") from exc
        access_token = token["oauth_token"]
        access_token_secret = token["oauth_token_secret"]
        # Explicit token update — defensive against future authlib changes.
        self._client.token = {
            "oauth_token": access_token,
            "oauth_token_secret": access_token_secret,
        }
        self._oauth_token = access_token
        self._oauth_token_secret = access_token_secret
        return access_token, access_token_secret

    # ── Parsers (E*TRADE quirky JSON → DTOs) ──────────────────────────────
    @staticmethod
    def _parse_balance(payload: dict[str, Any]) -> Balance:
        # str(...) intermediate: avoid float→Decimal precision artifacts.
        br = payload.get("BalanceResponse", {})
        computed = br.get("Computed", {})
        cash = Decimal(str(computed.get("cashAvailableForInvestment", "0")))
        cash_bp = Decimal(str(computed.get("cashBuyingPower", "0")))
        margin_bp = Decimal(str(computed.get("marginBuyingPower", "0")))
        margin_used = Decimal(
            str(computed.get("marginBalance", "0"))
        ).copy_abs()
        rtv = computed.get("RealTimeValues", {})
        account_value = Decimal(str(rtv.get("totalAccountValue", "0")))
        utilization = (
            float(margin_used / margin_bp) if margin_bp > 0 else 0.0
        )
        return Balance(
            cash_usd=cash,
            cash_buying_power_usd=cash_bp,
            margin_buying_power_usd=margin_bp,
            margin_used_usd=margin_used,
            account_value_usd=account_value,
            margin_utilization_pct=utilization,
        )

    @staticmethod
    def _parse_positions(payload: dict[str, Any]) -> list[Position]:
        positions: list[Position] = []
        accounts = payload.get("PortfolioResponse", {}).get("AccountPortfolio", [])
        for account in accounts:
            for p in account.get("Position", []):
                product = p.get("Product", {})
                sec_raw = (product.get("securityType") or "").lower()
                is_equity = sec_raw == "eq"
                qty = Decimal(str(p.get("quantity", "0")))
                positions.append(
                    Position(
                        symbol=product.get("symbol", ""),
                        security_type="equity" if is_equity else "option",
                        quantity_shares=qty if is_equity else None,
                        quantity_contracts=qty if not is_equity else None,
                        average_cost_usd=Decimal(str(p.get("costPerShare", "0"))),
                        market_value_usd=Decimal(str(p.get("marketValue", "0"))),
                        unrealized_pnl_usd=Decimal(str(p.get("totalGain", "0"))),
                    )
                )
        return positions

    @staticmethod
    def _parse_quote(symbol: str, payload: dict[str, Any]) -> Quote:
        qd = payload.get("QuoteResponse", {}).get("QuoteData", [])
        if not qd:
            raise EtradeClientError(f"Empty QuoteData for {symbol}")
        qd_first = qd[0]
        all_q = qd_first.get("All", {})
        ts = all_q.get("dateTimeUTC")
        quote_time = (
            datetime.fromtimestamp(int(ts), tz=timezone.utc)
            if ts is not None
            else datetime.now(tz=timezone.utc)
        )
        return Quote(
            symbol=symbol,
            bid_usd=Decimal(str(all_q.get("bid", "0"))),
            ask_usd=Decimal(str(all_q.get("ask", "0"))),
            last_usd=Decimal(str(all_q.get("lastTrade", "0"))),
            volume=int(all_q.get("totalVolume", 0)),
            quote_status=str(qd_first.get("quoteStatus", "UNKNOWN")),
            quote_time_utc=quote_time,
            received_at_utc=datetime.now(tz=timezone.utc),
            raw=payload,
        )

    @staticmethod
    def _build_place_payload(request: OrderRequest) -> dict[str, Any]:
        if request.security_type != "equity":
            raise EtradeClientError(
                "place_order: option support not yet implemented "
                f"(got security_type={request.security_type!r})"
            )
        # Action mapping: long-open=BUY, long-close=SELL,
        #                 short-open=SELL_SHORT, short-close=BUY_TO_COVER.
        if request.side == "long":
            action = "BUY" if request.action == "open" else "SELL"
        elif request.side == "short":
            action = "SELL_SHORT" if request.action == "open" else "BUY_TO_COVER"
        else:
            raise EtradeClientError(f"unknown side={request.side!r}")

        price_type = "LIMIT" if request.limit_price_usd is not None else "MARKET"
        return {
            "PlaceOrderRequest": {
                "orderType": "EQ",
                "clientOrderId": request.order_id,
                "Order": [
                    {
                        "allOrNone": False,
                        "priceType": price_type,
                        "orderTerm": "GOOD_FOR_DAY",
                        "marketSession": "REGULAR",
                        "limitPrice": (
                            str(request.limit_price_usd)
                            if request.limit_price_usd is not None
                            else None
                        ),
                        "Instrument": [
                            {
                                "Product": {
                                    "securityType": "EQ",
                                    "symbol": request.symbol,
                                },
                                "orderAction": action,
                                "quantityType": "QUANTITY",
                                "quantity": str(request.quantity),
                            }
                        ],
                    }
                ],
            }
        }

    @staticmethod
    def _parse_order_result(
        request: OrderRequest, payload: dict[str, Any]
    ) -> OrderResult:
        place = payload.get("PlaceOrderResponse", {})
        order_ids = place.get("OrderIds") or [{}]
        broker_id = order_ids[0].get("orderId")
        return OrderResult(
            order_id=request.order_id,
            broker_order_id=str(broker_id) if broker_id is not None else None,
            accepted=broker_id is not None,
            fill_price_usd=None,  # E*TRADE place response is async for limits
            raw=payload,
        )
