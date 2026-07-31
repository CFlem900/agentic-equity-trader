"""
Application configuration — the single Pydantic-typed contract for every
runtime parameter this auto-trader observes.

Forensic-First Principle
------------------------
No code outside this module is permitted to call `os.environ[...]` or
`os.getenv(...)`. Every tunable is declared, typed, and validated here at
process start. If a setting isn't in this file, it does not exist for this
system. At session start the resolved `Settings` instance should be
serialized into the audit log so any future post-mortem can answer
"what was this process configured to do?" deterministically.
"""
from __future__ import annotations

from decimal import Decimal
from functools import lru_cache

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        # extra="forbid": any unrecognized env var fails startup.
        # Forensic justification: silent extras let typo'd flags appear
        # to "work" while the system runs on defaults. Loud failure here
        # forces the operator to reconcile env vs. code at deploy time.
        extra="forbid",
    )

    # ──────────────────────────────────────────────────────────────────────
    # E*TRADE OAuth 1.0a Credentials
    # ──────────────────────────────────────────────────────────────────────
    # What:  The consumer key/secret pair issued by E*TRADE that authorizes
    #        every API call this process will ever make on behalf of the
    #        account.
    # Forensic justification:  These keys are the *capability* to move real
    #        money. They MUST come from a secret store / .env file and never
    #        be committed to git or written to logs. `SecretStr` masks the
    #        value in any `repr()`/traceback; access the raw string only at
    #        the OAuth signing boundary via `.get_secret_value()`.
    # Optionality:  Required whenever the E*TRADE client is in play; the
    #        paper-broker path (USE_PAPER_BROKER=True) never constructs
    #        EtradeClient, so credential-free demo boots are permitted
    #        there. The model validator at the bottom of this class
    #        enforces the pairing loudly at startup.
    ETRADE_CONSUMER_KEY: SecretStr | None = Field(
        default=None,
        description="E*TRADE OAuth 1.0a consumer key for this application.",
    )
    ETRADE_CONSUMER_SECRET: SecretStr | None = Field(
        default=None,
        description="E*TRADE OAuth 1.0a consumer secret. Pairs with ETRADE_CONSUMER_KEY.",
    )

    # ──────────────────────────────────────────────────────────────────────
    # E*TRADE OAuth 1.0a Access Tokens (per-day, expire midnight ET)
    # ──────────────────────────────────────────────────────────────────────
    # What:  The per-day access token / secret pair issued after the
    #        operator runs scripts/etrade_auth.py and pastes the result
    #        into .env. Distinct from the consumer key/secret, which are
    #        application-level and stable across sessions; access tokens
    #        rotate every trading day.
    # Forensic justification:  These authorize the bot to act on the
    #        user's E*TRADE account. SecretStr masks them in
    #        repr()/tracebacks; raw access via .get_secret_value() only
    #        at the OAuth signing boundary inside EtradeClient. Required
    #        (not optional) so misconfigured deploys fail loud at boot
    #        rather than silently running against an unauthenticated
    #        client all day.
    ETRADE_ACCESS_TOKEN: SecretStr | None = Field(
        default=None,
        description=(
            "E*TRADE OAuth 1.0a access token for the trading day. "
            "Minted by scripts/etrade_auth.py."
        ),
    )
    ETRADE_ACCESS_SECRET: SecretStr | None = Field(
        default=None,
        description=(
            "E*TRADE OAuth 1.0a access token secret. Pairs with "
            "ETRADE_ACCESS_TOKEN."
        ),
    )

    # ──────────────────────────────────────────────────────────────────────
    # Environment Toggle
    # ──────────────────────────────────────────────────────────────────────
    # What:  Selects sandbox vs. production E*TRADE endpoints.
    # Forensic justification:  The sandbox/production decision determines
    #        whether real capital is at risk. Default is True (sandbox) so
    #        any missing-config or first-boot scenario fails into the safer
    #        mode. Production deploys MUST explicitly set this to false; the
    #        audit log records the resolved value at session start, so we
    #        can always prove which environment a given trade ran against.
    IS_SANDBOX_MODE: bool = Field(
        default=True,
        description=(
            "When True, route all orders to the E*TRADE sandbox host. "
            "Default-True is a safety invariant: misconfiguration cannot "
            "accidentally place real-money orders."
        ),
    )

    # ──────────────────────────────────────────────────────────────────────
    # Risk Caps
    # ──────────────────────────────────────────────────────────────────────
    # What:  Hard ceiling on portfolio margin utilization, expressed as a
    #        fraction of buying power (0.50 = 50%).
    # Forensic justification:  The pre-trade gate consults this value before
    #        sending any order; orders that would push margin usage above
    #        this fraction are rejected and the row is written with
    #        `status='shadow_blocked'` and `shadow_block_reason='margin_cap'`.
    #        Stored as a fraction (not a percent integer) so the comparison
    #        is unit-safe. Validated to (0, 1] to forbid nonsensical values.
    MAX_MARGIN_UTILIZATION_PCT: float = Field(
        default=0.50,
        gt=0.0,
        le=1.0,
        description=(
            "Maximum allowed portfolio margin utilization, as a fraction of "
            "buying power. Hard ceiling enforced by the pre-trade gate."
        ),
    )

    # ──────────────────────────────────────────────────────────────────────
    # Live Trading Toggle
    # ──────────────────────────────────────────────────────────────────────
    # What:  Master kill-switch for placing real orders. When False, the
    #        AutoTrader cycle still runs end-to-end (fetches data, runs
    #        the cascade, evaluates every candidate), but every survivor
    #        is recorded as a shadow trade with
    #        shadow_block_reason='live_trading_disabled' instead of being
    #        sent to the broker.
    # Forensic justification:  Default is False so misconfiguration cannot
    #        accidentally start firing real orders. Promoting to True is a
    #        deliberate, audit-logged action — the resolved value is
    #        recorded at session start. This flag is independent of
    #        IS_SANDBOX_MODE: shadow-only against the production data host
    #        and live-against-sandbox are both valid combinations.
    LIVE_TRADING_ENABLED: bool = Field(
        default=False,
        description=(
            "Master kill-switch. When False, surviving cascade candidates "
            "are logged as shadow trades instead of being sent to the broker."
        ),
    )

    # ──────────────────────────────────────────────────────────────────────
    # Drawdown Killswitch
    # ──────────────────────────────────────────────────────────────────────
    # What:  Maximum tolerated equity drawdown from peak before the
    #        DrawdownManager latches the killswitch and stops trading.
    #        Stored as a fraction (0.10 = 10%); validated to (0, 1].
    # Forensic justification:  This is a permanent-stop threshold, not a
    #        position-sizing knob. Once breached for the required number
    #        of consecutive cycles (defense against transient broker
    #        noise), trading halts and requires explicit operator
    #        intervention to re-arm. The resolved value is logged at
    #        manager start so post-mortem analysis can answer "how much
    #        rope did the operator give the system that day?"
    MAX_DRAWDOWN_PCT: float = Field(
        default=0.10,
        gt=0.0,
        le=1.0,
        description=(
            "Equity drawdown from peak that triggers the killswitch, as "
            "a fraction (0.10 = 10%). Latches permanently after the "
            "required number of consecutive breach cycles."
        ),
    )

    # ──────────────────────────────────────────────────────────────────────
    # Database
    # ──────────────────────────────────────────────────────────────────────
    # What:  Async SQLAlchemy URL for the audit / state database.
    # Forensic justification:  Every order intent, shadow block, fill, and
    #        exit is persisted here. The driver MUST be async (aiosqlite,
    #        asyncpg, ...) because the trading event loop must never block
    #        on I/O. SQLite is acceptable for local dev only; production
    #        MUST point at a Postgres instance with backups. The resolved
    #        URL (with credentials redacted) is logged at session start.
    DATABASE_URL: str = Field(
        default="postgresql+psycopg://etrader:etrader_local_dev@localhost:5434/etrader_autotrader",
        description="Async SQLAlchemy database URL. Must use an async-capable driver.",
    )

    # ──────────────────────────────────────────────────────────────────────
    # E*TRADE Account Selection
    # ──────────────────────────────────────────────────────────────────────
    # What:  The accountIdKey identifying which E*TRADE account to trade.
    #        Discovered via scripts/etrade_auth.py during OAuth bootstrap
    #        (printed alongside the access token on successful handshake).
    # Forensic justification:  Most account-scoped E*TRADE endpoints
    #        (/v1/accounts/{accountIdKey}/balance, /portfolio,
    #        /orders/place, ...) require this in the URL path. Pinning it
    #        in env makes session-start logging show explicitly which
    #        account the process trades against — eliminates "wrong
    #        account" mistakes during operator handoff.
    # Optionality:  Required in E*TRADE mode (enforced by the model
    #        validator at the bottom of this class); the paper-broker
    #        path never touches an account and may boot without it.
    ETRADE_ACCOUNT_ID_KEY: str | None = Field(
        default=None,
        description=(
            "E*TRADE accountIdKey for the account to trade. Discovered "
            "via scripts/etrade_auth.py at OAuth bootstrap time."
        ),
    )

    # ──────────────────────────────────────────────────────────────────────
    # Sandbox Balance Stub (workaround for E*TRADE sandbox returning $0)
    # ──────────────────────────────────────────────────────────────────────
    # What:  When IS_SANDBOX_MODE=True AND this is set to a positive Decimal,
    #        EtradeClient.get_balance() short-circuits the real broker call
    #        and returns a synthetic Balance with
    #          account_value_usd        = this value
    #          cash_buying_power_usd    = this value
    #          margin_buying_power_usd  = this value
    #          margin_used_usd          = 0
    #          margin_utilization_pct   = 0.0
    # Forensic justification:  The E*TRADE sandbox is known to return all-
    #        zero balances for every sandbox account (a long-standing bug
    #        on their side), which causes the pre-trade buying_power gate
    #        to reject every candidate before it ever reaches the order-
    #        submission code. The stub exists purely to exercise the
    #        order-placement → fill-detection → outcome-tracking code path
    #        end-to-end. It is gated on IS_SANDBOX_MODE so it can never
    #        accidentally engage in production. Default is None
    #        (fail-closed: no stubbing unless explicitly requested in .env).
    #        The active stub value is logged at INFO during EtradeClient
    #        startup so any post-mortem can answer "was this trade gated
    #        against real or stubbed buying power?".
    SANDBOX_STUB_BALANCE_USD: Decimal | None = Field(
        default=None,
        description=(
            "When set and IS_SANDBOX_MODE=true, get_balance() returns a "
            "synthetic Balance with NAV/cash_BP/margin_BP all equal to "
            "this USD value. Workaround for the E*TRADE sandbox "
            "returning $0 for every account."
        ),
    )

    # ──────────────────────────────────────────────────────────────────────
    # Exit Strategy (BracketExitStrategy)
    # ──────────────────────────────────────────────────────────────────────
    # What:  Threshold parameters for the bracket exit strategy. Any
    #        single condition that fires closes the position; the first
    #        to fire wins. All three are independently optional.
    # Forensic justification:  Exit conditions are signal-source state
    #        that determines when realized PnL is locked in. Persisting
    #        them in Settings (not the strategy class) means the resolved
    #        thresholds are logged at boot and any post-mortem can answer
    #        "what was the stop/target/time configuration when this trade
    #        closed?" without grepping commit history.
    # Units:  bps = basis points (100 bps = 1%). seconds for time stop.
    #        bps are integers so the configured value is exact in the
    #        audit log (no float-drift between session and DB).

    EXIT_STOP_LOSS_BPS: int | None = Field(
        default=None,
        ge=0,
        description=(
            "Close a position when its unrealized loss reaches this many "
            "basis points (100 = 1%) below fill_price_usd. Disabled when "
            "None. Disabled by default because the sandbox returns static "
            "quotes; flip on in production."
        ),
    )
    EXIT_TAKE_PROFIT_BPS: int | None = Field(
        default=None,
        ge=0,
        description=(
            "Close a position when its unrealized gain reaches this many "
            "basis points (100 = 1%) above fill_price_usd. Disabled when "
            "None. Same sandbox rationale as stop loss."
        ),
    )
    EXIT_TIME_STOP_SECONDS: int | None = Field(
        default=60,
        ge=1,
        description=(
            "Close any position that has been open for at least this many "
            "seconds (measured from filled_at to evaluation time). Phase 1 "
            "default 60s so the demoable closed-trade path is visible "
            "without depending on price movement (sandbox quotes are "
            "static). Set to None in production to disable the time stop "
            "and rely purely on stop_loss / take_profit signals."
        ),
    )

    # ──────────────────────────────────────────────────────────────────────
    # Risk-Based Position Sizing (Bankroll Management)
    # ──────────────────────────────────────────────────────────────────────
    # What:  Fraction of the available bankroll the entry strategy is
    #        permitted to risk on a single trade. Combined with the
    #        stop-loss distance, this yields a deterministic share count
    #        and replaces the prior Phase-1 fixed-share placeholder.
    #
    #        Formula (in BaselineMomentumStrategy._calculate_quantity):
    #          risk_dollars    = bankroll × BANKROLL_RISK_PER_TRADE_PCT
    #          stop_distance   = ask × (EXIT_STOP_LOSS_BPS / 10_000)
    #          shares_risk     = risk_dollars / stop_distance
    #          shares_notional = MAX_NOTIONAL_PER_TRADE_USD / ask
    #          final_shares    = floor( min(shares_risk, shares_notional) )
    #
    # Forensic justification:  Risk-of-ruin theory says fractional-Kelly-
    #        style sizing (typically 0.5–2% of equity per trade) bounds
    #        drawdown probability over long sequences. Hard-coded share
    #        counts violate this property — 10 shares of a $580 instrument
    #        is $5,800 notional regardless of bankroll, which is either
    #        under-deployed (small account) or over-leveraged (large
    #        account). Sourcing this from Settings keeps the value in the
    #        boot log so post-mortems can answer "what risk policy was in
    #        effect when this trade fired?".
    # Bounds:  (0, 0.10]. 10% is a sanity ceiling — anything above is
    #        almost certainly a sizing bug, not a deliberate policy choice.
    # Bankroll source note:  Phase 1 reads `margin_buying_power_usd` from
    #        the broker Balance (matches what the cascade's buying_power
    #        gate checks). A future cash-only strategy would consult
    #        `cash_buying_power_usd` instead; see broker_protocol.Balance
    #        for the explicit separation rationale.
    BANKROLL_RISK_PER_TRADE_PCT: float = Field(
        default=0.01,
        gt=0.0,
        le=0.10,
        description=(
            "Fraction of margin buying power risked per trade, used by "
            "the entry strategy's sizing formula. 0.01 = 1%."
        ),
    )

    # ──────────────────────────────────────────────────────────────────────
    # Maximum Single-Trade Notional (Tight-Stop Guard)
    # ──────────────────────────────────────────────────────────────────────
    # What:  Hard ceiling on the dollar notional of any single trade,
    #        regardless of what the risk-based formula computes. Applied
    #        AFTER risk-based sizing; the smaller of the two share counts
    #        wins.
    # Forensic justification:  When the stop-loss distance is very tight,
    #        the risk formula can call for an absurd notional. Example,
    #        $100k bankroll, 1% risk, 10 bps stop on $580 instrument:
    #          shares = ($100k × 0.01) / ($580 × 0.001) ≈ 1,724 shares
    #          notional ≈ $1,000,000
    #        That over-concentrates idiosyncratic / fat-tail risk into one
    #        symbol. The cap is the second guard: even with a pathological
    #        stop, no single position exceeds this dollar amount. The
    #        $10k default is sandbox-conservative; production deploys
    #        should review against expected NAV. Decimal(18,4) matches
    #        the trades-table price column precision.
    # Bounds:  > 0. No upper bound — operator owns the ceiling.
    MAX_NOTIONAL_PER_TRADE_USD: Decimal = Field(
        default=Decimal("10000.0000"),
        gt=Decimal("0"),
        description=(
            "Maximum USD notional per single trade. Hard cap applied "
            "after the risk-based sizing formula."
        ),
    )

    # ──────────────────────────────────────────────────────────────────────
    # Paper Broker Toggle
    # ──────────────────────────────────────────────────────────────────────
    # What:  Selects which broker implementation the lifespan injects.
    #        When False (default), the app uses EtradeClient against
    #        E*TRADE's real OAuth endpoint (sandbox or production per
    #        IS_SANDBOX_MODE). When True, the app uses PaperBroker:
    #        an in-process broker that maintains its own cash +
    #        positions ledger and pulls live quotes from a free public
    #        feed (Yahoo Finance v8 chart endpoint).
    # Forensic justification:  The E*TRADE sandbox returns broken /
    #        static data (see Section 9 in AGENTS.md — $0 balances,
    #        order endpoints return HTTP 500, quotes don't move). That
    #        makes it useless for evaluating predictive entry models
    #        against real market movement. PaperBroker fills that gap:
    #        REAL quotes, FAKE money, INTERNAL ledger we control. The
    #        resolved value is logged at boot so any post-mortem can
    #        answer "was this trade run against live broker, sandbox,
    #        or the paper broker?" deterministically. Default is False
    #        so an unconfigured deploy never silently routes trades
    #        through the paper layer.
    # Bankroll seed:  When True, PaperBroker REQUIRES
    #        SANDBOX_STUB_BALANCE_USD to be set (it seeds
    #        _settled_cash_usd). PaperBroker raises at construction
    #        time if it isn't.
    USE_PAPER_BROKER: bool = Field(
        default=False,
        description=(
            "When True, route all broker calls through the in-process "
            "PaperBroker (live Yahoo quotes, internal cash + positions "
            "ledger) instead of EtradeClient. Default False — opt in "
            "explicitly."
        ),
    )

    @model_validator(mode="after")
    def _require_etrade_credentials_unless_paper(self) -> "Settings":
        """Fail loud at boot if the E*TRADE path is selected without creds.

        The paper broker never touches E*TRADE, so credential-free boots
        are permitted there; every other configuration must supply the
        full OAuth credential set or the process refuses to start.
        """
        if not self.USE_PAPER_BROKER:
            missing = [
                name
                for name in (
                    "ETRADE_CONSUMER_KEY",
                    "ETRADE_CONSUMER_SECRET",
                    "ETRADE_ACCESS_TOKEN",
                    "ETRADE_ACCESS_SECRET",
                    "ETRADE_ACCOUNT_ID_KEY",
                )
                if getattr(self, name) is None
            ]
            if missing:
                raise ValueError(
                    "USE_PAPER_BROKER is False (E*TRADE mode) but these "
                    f"credentials are unset: {', '.join(missing)}. Either "
                    "supply them in .env (see .env.example) or set "
                    "USE_PAPER_BROKER=true for a credential-free demo run."
                )
        return self


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Cached settings accessor.

    Pydantic validates on first call; subsequent calls return the same
    instance. This makes configuration effectively immutable after process
    start — a forensic property the audit log relies on (we can quote the
    resolved settings once at boot and trust they don't drift mid-run).
    """
    return Settings()
