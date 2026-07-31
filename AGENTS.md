# ETrader AutoTrader — Architecture & Conventions

> The deep-dive reference for this codebase: architecture, repository
> layout, load-bearing conventions, and the reasoning behind each
> invariant. Start with the [README](README.md) for the overview and
> quickstart; read this before making non-trivial changes. It doubles
> as context for AI coding assistants — hence the filename. Every
> section is self-contained; jump to the part the task needs.

---

## 1. One-paragraph summary

ETrader AutoTrader is a single-user, forensic-first equity auto-trader
that connects to E\*TRADE via OAuth 1.0a, runs a configurable strategy
cascade every ~60 seconds, and persists every decision (intent, shadow
block, fill, exit, realized P&L) to a Postgres audit log. It is a
greenfield Python 3.14 project running on Windows, FastAPI for the
HTTP surface, SQLAlchemy async + psycopg 3 for persistence, alembic
for schema migrations, HTMX for the UI, and a small fleet of background
tasks for cycle execution, drawdown monitoring, and synthetic sandbox
fill simulation. The current operational mode is **sandbox + live**:
candidates flow through real OAuth-authenticated quote endpoints, but
balance/order placement are stubbed because the E\*TRADE sandbox
returns $0 balances and HTTP 500 on every order endpoint.

---

## 2. How to assist with this codebase (LLM instructions)

When a user asks you to help with this project, follow these rules:

1. **Respect the forensic conventions** (Section 5). They override
   generic best practices when there is a conflict. Examples:
   - Use `side='long'`/`'short'`, never `'buy'`/`'sell'`.
   - All timestamps are UTC, tz-aware. Never use `datetime.now()`
     without `tz=timezone.utc`.
   - Column suffixes are load-bearing: `_usd`, `_shares`, `_contracts`.
   - No bare `os.environ` / `os.getenv` in application code. All
     config goes through `app.core.config.Settings`.

2. **Present diffs before writing** when changes touch multiple files
   or are non-trivial. The human prefers an approval gate.

3. **Logging-level discipline**:
   - `ERROR` is reserved for pipeline-halting state corruption.
   - Gracefully-handled retries / failures log at `WARNING` with
     `exc_info=True`.
   - Normal operational events use `INFO`.

4. **Fail-closed defaults**: any ambiguous broker/market signal must
   halt trading, not proceed. Examples in code: stale quotes, $0
   buying power, halt-detected responses.

5. **Single-worker invariant**: the FastAPI app MUST run with
   `workers=1`. Trading-loop state, drawdown peak, killswitch latch,
   and OutcomeTracker caches are in-process. Never suggest gunicorn
   workers, uvicorn `--workers > 1`, or per-request global state
   mutations.

6. **No bare `datetime.now()`**: it returns naive datetimes which
   compare-fail against the tz-aware DateTime(timezone=True) columns.
   Always `datetime.now(tz=timezone.utc)`.

7. **Side = position side, not order action**. The schema and code
   store `'long'`/`'short'`. Order actions (`'open'`/`'close'`) are a
   separate field. Buy/sell are derived: long-open=buy,
   long-close=sell, short-open=sell, short-close=buy.

8. **When in doubt about a setting's behavior**: read `app/core/config.py`
   — every setting has a block comment with a "Forensic justification"
   section explaining why it exists.

---

## 3. Repository layout

```
ETrader_AutoTrader/
├── app/
│   ├── __init__.py
│   ├── main.py                       # FastAPI app, lifespan, task wiring
│   ├── core/
│   │   └── config.py                 # Settings (Pydantic BaseSettings)
│   ├── models/
│   │   ├── trades.py                 # SQLAlchemy ORM, the trades table
│   │   └── bankroll.py               # Bankroll snapshot ORM
│   ├── services/
│   │   ├── broker_protocol.py        # Balance, Quote, OrderRequest,
│   │   │                             # OrderResult, BrokerInterface
│   │   ├── etrade_client.py          # E*TRADE OAuth + HTTP client
│   │   ├── paper_broker.py           # Credential-free broker (Yahoo quotes)
│   │   ├── market_data.py            # Quote caching/validation layer
│   │   ├── auto_trader.py            # Cascade + entry + exit
│   │   ├── drawdown_manager.py       # Killswitch with phantom-trip defenses
│   │   ├── pdt_compliance.py         # SEC PDT rule enforcement
│   │   ├── outcome_tracker.py        # Cohort metric aggregator (DB-only)
│   │   └── synthetic_fill.py         # Sandbox SUBMITTED -> FILLED loop
│   ├── strategies/
│   │   ├── base.py                   # StrategyInterface + StrategyAggregator
│   │   ├── baseline_momentum.py      # Phase 1 entry strategy
│   │   ├── predictive_ml.py          # Pluggable ML strategy scaffold
│   │   ├── _sizing.py                # Shared position-sizing helpers
│   │   ├── exit_base.py              # ExitStrategyInterface + ExitAggregator
│   │   └── bracket_exit.py           # Stop/target/time exit strategy
│   ├── web/
│   │   ├── routes.py                 # HTMX UI routes
│   │   └── queries.py                # Read-only DB queries for the UI
│   ├── templates/
│   │   ├── dashboard.html            # UI shell
│   │   └── _dashboard_body.html      # HTMX partial
│   └── static/
│       ├── css/style.css             # Dark theme
│       └── vendor/htmx.min.js        # Bundled HTMX 2.0.4
├── alembic/
│   ├── env.py                        # Async-aware alembic env
│   └── versions/                     # Migrations 0001_*, 0002_*, 0003_*
├── alembic.ini
├── scripts/
│   └── etrade_auth.py                # Interactive OAuth 1.0a handshake
├── tests/                            # pytest-asyncio tests for services
├── docker-compose.yml                # Postgres :5434
├── requirements.txt
├── run.py                            # Launcher (sets SelectorEventLoop)
├── .env                              # Secrets — gitignored
├── .env.example                      # Annotated template
└── .gitignore
```

---

## 4. Tech stack

| Layer | Choice | Notes |
|---|---|---|
| Python | 3.14 | Use `loop_factory=` not `set_event_loop_policy()` |
| Web framework | FastAPI 0.119 | Single worker only |
| ASGI server | uvicorn 0.39 | On Windows uvicorn hardcodes `ProactorEventLoop`; see Section 7 for the workaround |
| Templating | Jinja2 3.1 | Server-rendered HTML |
| UI augmentation | HTMX 2.0.4 | Bundled locally at `app/static/vendor/htmx.min.js` (no CDN dep) |
| Database | Postgres 16 (alpine, Docker) | Port 5434, container `etrader_autotrader_postgres` |
| ORM | SQLAlchemy 2.0 async | `Mapped[T] = mapped_column(...)` style |
| DB driver | **psycopg 3** (NOT asyncpg) | asyncpg has no prebuilt wheels for Python 3.14; psycopg has binary wheels but requires Windows SelectorEventLoop |
| Migrations | alembic 1.18 | Async env (`env.py` uses `loop_factory`) |
| Config | pydantic 2.13 + pydantic-settings 2.14 | `extra='forbid'` — any unrecognized env var fails startup |
| HTTP client | httpx 0.28 | Async |
| OAuth | Authlib 1.7 | OAuth 1.0a HMAC-SHA1 |
| Tests | pytest 8.4 + pytest-asyncio 1.3 | Some new code lacks tests; see Section 13 |

---

## 5. Forensic conventions (load-bearing)

These conventions are enforced across the codebase. Violating them will
make the audit log unreadable for post-mortems. If asked to add a new
column / model / field, you must respect these:

### 5.1 Side semantics

`side` stores the **position side**: exactly `'long'` or `'short'`. It
does **not** store order actions like `'buy'`/`'sell'`. Order action
(`'open'`/`'close'`) is a separate field on `OrderRequest`/`TradeCandidate`.
Mapping: long-open=buy, long-close=sell, short-open=sell, short-close=buy.

### 5.2 Timestamps

Every timestamp column is `DateTime(timezone=True)`. Every Python
datetime in this codebase MUST be tz-aware UTC:

```python
from datetime import datetime, timezone
now = datetime.now(tz=timezone.utc)   # correct
now = datetime.now()                  # FORBIDDEN — naive, compare-fails
now = datetime.utcnow()               # FORBIDDEN — also naive
```

### 5.3 Unit-suffixed column names

| Suffix | Meaning |
|---|---|
| `_usd` | USD amounts, stored as `Numeric(18, 4)` Decimal |
| `_shares` | Equity quantity, nullable when `security_type='option'` |
| `_contracts` | Option quantity, nullable when `security_type='equity'` |
| `_bps` | Basis points (100 bps = 1%), stored as int |
| `_pct` | Fraction in [0, 1]. NOT a percent integer. |
| `_seconds` | Duration in seconds, int or float |
| `_at` | Timestamp |

If you add a column without one of these suffixes when one applies,
that's a bug.

### 5.4 Settings discipline (no bare environ)

All configuration flows through `app.core.config.Settings`. Application
code must never call `os.environ[...]` or `os.getenv(...)`. The two
exceptions are bootstrap contexts: `scripts/etrade_auth.py` and
`alembic/env.py`, both of which run before the full Settings object
can be constructed (the OAuth tokens that Settings requires don't
exist yet at bootstrap time).

Every setting in `config.py` carries a block comment with:
- **What** the setting controls
- **Forensic justification** for why it exists
- **Default** value and the reasoning behind it

When adding a new setting, follow this pattern exactly.

### 5.5 Cascade drop classification

The pre-trade cascade has two distinct rejection classes:

1. **Data-quality drops** (`bad_quote`, `bad_spread`, `stale_quote`,
   `processing_error`): broken inputs, NOT counterfactuals. Increment
   the cycle counter only — do NOT write a DB row. These are noise.

2. **Risk / state rejections** (`pdt_rule`, `buying_power`,
   `margin_cap`, `already_in_position`, `live_trading_disabled`):
   true counterfactuals. Increment counter AND write a `shadow_blocked`
   row with full `strategy_tag` and `decision_inputs` preserved.

The cycle summary log line sorts drops by count DESC for on-call
visibility.

### 5.6 Status transitions

Trades follow exactly this DAG:

```
PENDING --> SUBMITTED --> FILLED --> CLOSED
       \--> REJECTED
       \--> SHADOW_BLOCKED      (terminal counterfactual)
       \--> CANCELLED
       \--> ERROR
```

A row is **never deleted**. A row's status only moves forward in the
DAG. There is no "uncancel" or "unclose" path.

### 5.7 Approval-gated workflow

The human reviews diffs before they land. When asked to make a change,
present the diff first and wait for explicit approval before writing
files. This applies especially to schema migrations, anything in
`broker_protocol.py`, and changes to the gate logic in `auto_trader.py`.

---

## 6. The trades table (audit spine)

Defined in [app/models/trades.py](app/models/trades.py). One row per
round-trip (open + close). The row is updated in place as the trade
moves through the status DAG; **never duplicate-insert for a close**.

### Schema summary

| Column | Type | Notes |
|---|---|---|
| `id` | `BigInteger` PK | autoincrement |
| `order_id` | `String(64)` | Our internal id, set at intent time, format `at-<uuid16>` |
| `broker_order_id` | `String(64)` nullable | Broker-assigned on accept; format `STUB-...` or `STUB-CLOSE-...` for synthetic |
| `symbol` | `String(32)` | e.g. `'SPY'` |
| `security_type` | enum `equity`/`option` | Postgres enum `security_type_enum` |
| `side` | enum `long`/`short` | Postgres enum `trade_side_enum` |
| `quantity_shares` | `Numeric(18,4)` nullable | Set iff equity |
| `quantity_contracts` | `Numeric(18,4)` nullable | Set iff option |
| `entry_price_usd` | `Numeric(18,4)` | Intent/limit price at submission |
| `fill_price_usd` | `Numeric(18,4)` nullable | Actual entry fill |
| `exit_price_usd` | `Numeric(18,4)` nullable | Actual close fill |
| `realized_pnl_usd` | `Numeric(18,4)` nullable | `(exit-fill) * qty * side_mult` |
| `shadow_block_reason` | `Text` nullable | NULL when not shadow-blocked |
| `strategy_tag` | `String(64)` indexed | e.g. `'baseline_momentum_v1'`, `'bracket_exit_v1'` |
| `decision_inputs` | `JSONB` on Postgres / JSON on SQLite | Strategy's signal vector + exit decision blob |
| `status` | enum (Section 5.6) | Postgres enum `trade_status_enum` |
| `created_at` | `DateTime(tz=True)` | server_default `now()`, indexed |
| `updated_at` | `DateTime(tz=True)` | server_default `now()`, onupdate `now()` |
| `submitted_at` | `DateTime(tz=True)` nullable | Set when order placed |
| `filled_at` | `DateTime(tz=True)` nullable | Set when fill detected |
| `closed_at` | `DateTime(tz=True)` nullable | Set when close detected |

### SQLAlchemy enum gotcha

The three enum columns use `SAEnum(..., values_callable=lambda x: [m.value for m in x])`.
This forces SQLAlchemy to send enum **values** (`"closed"`) rather than
the default of enum **names** (`"CLOSED"`). The Postgres enum types
defined by alembic migration 0001 use the lowercase values. Without
`values_callable`, every INSERT fails with `invalid input value for enum`.

If you add a new enum column, always include `values_callable`.

---

## 7. Windows event-loop quirk (critical)

psycopg 3 async does **not** work with the Windows default
`ProactorEventLoop`. It requires `SelectorEventLoop`. Two consequences:

1. **The app must be launched via [run.py](run.py)**, not
   `uvicorn app.main:app`. uvicorn 0.39 hardcodes `ProactorEventLoop`
   in `uvicorn/loops/asyncio.py:asyncio_loop_factory` on Windows,
   ignoring any `asyncio.set_event_loop_policy(...)` call.
   `run.py` works around this by calling `Server.serve()` directly
   inside `asyncio.run(..., loop_factory=asyncio.SelectorEventLoop)`.

2. **Alembic** does the same in `alembic/env.py`'s
   `run_migrations_online`: passes `loop_factory=` to `asyncio.run()`.

The selector loop has limited subprocess support on Windows. This app
does no asyncio subprocesses (only network I/O), so the limitation is
irrelevant. If a future feature needs subprocesses, it would have to
run in a separate process or use `loop.run_in_executor()` with the
standard library `subprocess` module.

`asyncio.set_event_loop_policy()` is deprecated in Python 3.14 and
slated for removal in 3.16. Use `loop_factory=` instead.

---

## 8. Trading cascade (per-cycle behavior)

Implemented in [app/services/auto_trader.py](app/services/auto_trader.py).
The entry and exit paths run on **independent asyncio tasks** with
independent cadences (see §11 for task wiring):

- `AutoTrader.run_entry_loop()` → calls `_run_entry_cycle()` every
  `cycle_interval_seconds` (default 60).
- `AutoTrader.run_exit_loop()`  → calls `_run_exit_cycle()` every
  `exit_interval_seconds`  (default  5).

Forensic justification for the split (post-2026-05-21 audit): a 60-s
decision cadence cannot enforce a 60-s time-stop (Nyquist floor →
hold ≥ 2× cadence), and any blocking await on the entry side used to
starve the exit pass too — observed as a 12-minute exit blackout that
drained 33 positions in a single batch. Splitting decouples the two
failure domains; `request_stop()` still drains both loops via a shared
`asyncio.Event`. Post-split verification (10 synthetic FILLED rows,
2026-05-21): mean hold 61.115 s, p99 61.117 s, σ 1.55 ms.

### Entry cycle (`_run_entry_cycle`)

```
┌─────────────────────────────────────────────────────────────┐
│ 1. candidate_source.fetch()  -> list[TradeCandidate]       │
│    (StrategyAggregator fans out to all entry strategies)   │
├─────────────────────────────────────────────────────────────┤
│ 2. broker.get_balance()                                    │
│    broker.get_positions()                                  │
│    (sandbox stub short-circuits get_balance)               │
├─────────────────────────────────────────────────────────────┤
│ 3. For each candidate, _pre_trade_checks():                │
│      data-quality gates:                                   │
│        bad_quote, bad_spread, stale_quote  (counter only)  │
│      risk/state gates:                                     │
│        already_in_position                                 │
│        buying_power      (notional > margin_buying_power)  │
│        margin_cap        (Settings.MAX_MARGIN_UTILIZATION) │
│        pdt_rule          (if pdt_checker configured)       │
│      Each risk drop writes a shadow_blocked row.           │
├─────────────────────────────────────────────────────────────┤
│ 4. Survivors:                                              │
│    if LIVE_TRADING_ENABLED:                                │
│       broker.place_order() -> SUBMITTED row                │
│    else:                                                   │
│       shadow_blocked row with reason='live_trading_disabled'│
├─────────────────────────────────────────────────────────────┤
│ 5. Log one INFO summary line:                              │
│    CASCADE cycle #N | in=X passed=Y |                      │
│      drops: name=count, ...                                │
└─────────────────────────────────────────────────────────────┘
```

### Exit cycle (`_run_exit_cycle`)

```
┌─────────────────────────────────────────────────────────────┐
│ 1. _evaluate_exits():                                      │
│    a. SELECT * FROM trades WHERE status='filled'           │
│    b. exit_source.fetch(open_positions) -> ExitCandidates  │
│    c. asyncio.gather(_process_exit_candidate(ec) for ec):  │
│       - data-quality gate (slim, see below)                │
│       - broker.place_order(action='close')                 │
│       - UPDATE the existing trade row in place:            │
│           status='closed'                                  │
│           exit_price_usd = fill from broker (or limit)     │
│           realized_pnl_usd = (exit-fill)*qty*side_mult     │
│           closed_at = now                                  │
│           decision_inputs['exit'] = {...}                  │
├─────────────────────────────────────────────────────────────┤
│ 2. Quiet logging: emit INFO only when closed_count > 0     │
│    (5-s cadence × 17k ticks/day; per-tick INFO would       │
│     drown the entry-cycle summary line)                    │
│    EXIT cycle #N | closed=K                                │
└─────────────────────────────────────────────────────────────┘
```

### Why exits skip some gates

`_exit_data_quality_checks` validates only good/fresh quote. It does
**not** run buying_power, margin_cap, already_in_position, or
pdt_rule:

- `buying_power` / `margin_cap`: a close FREES margin, doesn't consume it.
- `already_in_position`: the close REQUIRES being in a position.
- `pdt_rule`: closing a position doesn't trigger PDT classification
  (opening intraday round-trips does).

---

## 9. Sandbox stub layer (current operational mode)

The E\*TRADE sandbox is broken in two ways that this codebase explicitly
works around:

1. **Every sandbox account returns $0 across all balance fields.**
   Workaround: `SANDBOX_STUB_BALANCE_USD` setting (default `None`).
   When set, `EtradeClient.get_balance()` returns a synthetic Balance
   with NAV/cash_BP/margin_BP all equal to this value.

2. **Order endpoints (preview and place) return HTTP 500 with
   `code:100, "service not currently available"` unconditionally.**
   Confirmed empirically. Workaround: `EtradeClient.place_order()`
   short-circuits to a synthetic OrderResult when the sandbox stub
   is active. The synthetic broker_order_id is prefixed `STUB-` (for
   opens) or `STUB-CLOSE-` (for closes).

Two guards must BOTH pass for the stub to activate:

```python
if (
    self._settings.IS_SANDBOX_MODE
    and self._settings.SANDBOX_STUB_BALANCE_USD is not None
):
    ...  # stub path
```

This means the stub is **unreachable in production** regardless of how
`SANDBOX_STUB_BALANCE_USD` is set — the `IS_SANDBOX_MODE` guard makes
the path inaccessible.

### Asymmetric fill model

- **Opens** (`action='open'`): stub returns `fill_price_usd=None`. The
  `synthetic_fill_loop` background task scans for SUBMITTED rows with
  `broker_order_id LIKE 'STUB-%'` that are older than 3 seconds, and
  transitions them to FILLED with `fill_price_usd = entry_price_usd`.

- **Closes** (`action='close'`): stub returns `fill_price_usd` set
  directly from the request's limit price (bid for long exits, ask
  for short exits). The CLOSED row is written synchronously in the
  same cycle — no background loop needed.

The asymmetry exists because closes terminate the trade row's
lifecycle (no further status transitions); they need to settle
synchronously to compute realized P&L in the same cycle.

### Quote and positions are NOT stubbed

`get_quote` and `get_positions` still hit E\*TRADE. This means sandbox
runs require valid OAuth tokens; tokens expire on idle (~2 hours) and
at midnight Eastern. If we wanted a fully self-contained sandbox demo
(no daily OAuth ritual), we'd extend the stub to cover these too —
but that work has not been done.

### Paper broker mode (alternative to the sandbox stub)

When the sandbox-stub workarounds aren't enough — specifically, when
you need REAL price movement to evaluate a predictive entry model —
set `USE_PAPER_BROKER=true` in `.env`. The lifespan then injects
`PaperBroker` ([app/services/paper_broker.py](app/services/paper_broker.py))
instead of `EtradeClient`. Both satisfy the same `BrokerInterface`
Protocol so the cascade, exit loop, bankroll sweep, and market-data
layer all work unchanged.

PaperBroker:
- **Real quotes** — Yahoo Finance v8 chart endpoint (`regularMarketPrice`),
  fetched via httpx on every `get_quote` call. No OAuth required.
- **Fake money** — internal `_settled_cash_usd`, seeded from
  `SANDBOX_STUB_BALANCE_USD` at construction. PaperBroker raises at
  `__init__` if the stub balance is `None` (same fail-closed reasoning
  as the rest of the system).
- **Internal ledger** — `_positions` dict keyed by symbol; instant
  fills, no `synthetic_fill_loop` needed. `broker_order_id` is
  prefixed `PAPER-`.

Boot log signature when paper mode is active:
```
lifespan_broker_selected impl=paper_broker stub_balance_usd=100000
paper_broker_started settled_cash_usd=100000 spread_bps=2
```

Phase 1 limitations (documented in `paper_broker.py` module docstring):

- **Long-only**. Shorts return `accepted=False` with
  `raw.reason="shorts_not_supported_cash_account"` — matches the
  cash-account model (cash accounts cannot short).
- **Synthetic bid/ask**. Yahoo's chart endpoint exposes only
  `regularMarketPrice`. PaperBroker synthesizes a 2 bps total spread
  (1 bp each side). `Quote.quote_status="YAHOO_CHART"` makes the
  provenance explicit; strategies that key off `quote_status` can
  treat this differently from a real top-of-book.
- **Instant fill** at ask (open) / bid (close), no queue, no partial
  fills. Limit price IS honored — rejects with `reason="limit_not_crossed"`
  if the quote moved above the limit between strategy decision and
  broker call.
- **Cash-account model**: `margin_buying_power_usd ==
  cash_buying_power_usd == _settled_cash_usd`. `margin_used_usd == 0`.
  The cascade's `buying_power` gate consults `margin_buying_power_usd`,
  so sizing and gating stay aligned within a cycle.

Rejection reasons that surface as structured `OrderResult.raw`:

| `raw.reason` | When |
|---|---|
| `shorts_not_supported_cash_account` | `side='short'` open |
| `insufficient_settled_cash` | Cost exceeds `_settled_cash_usd` |
| `limit_not_crossed` | Live ask moved above the strategy's limit |
| `no_open_position` | Close on a symbol we don't hold |
| `close_quantity_exceeds_position` | Close qty > held qty |
| `quote_fetch_failed` | Yahoo request failed (network, 429, 5xx) |
| `unknown_action` | `action` neither `'open'` nor `'close'` |

PDT still applies in paper mode — the audit table still records same-
day round-trips, so `PDTComplianceChecker` will block after 3
round-trips in a 7-calendar-day window. To exercise sustained paper
trading without PDT lockout, switch to a cash-account-style strategy
or wait the rolling window out.

See [tests/test_paper_broker.py](tests/test_paper_broker.py) for the
14 contract tests covering construction validation, fill math
(open/close/pyramid), all six rejection reasons, balance/positions
mark-to-market, and the empty-positions short-circuit.

---

## 10. Settings catalog

All defined in [app/core/config.py](app/core/config.py) as
`Settings(BaseSettings)`. `extra='forbid'`: any unrecognized env var
fails boot loudly.

| Setting | Type | Default | Purpose |
|---|---|---|---|
| `ETRADE_CONSUMER_KEY` | `SecretStr` | required | App-level OAuth key |
| `ETRADE_CONSUMER_SECRET` | `SecretStr` | required | App-level OAuth secret |
| `ETRADE_ACCESS_TOKEN` | `SecretStr` | required | Per-day OAuth token (minted by `scripts/etrade_auth.py`) |
| `ETRADE_ACCESS_SECRET` | `SecretStr` | required | Per-day OAuth token secret |
| `ETRADE_ACCOUNT_ID_KEY` | `str` | required | Which E\*TRADE account to trade |
| `IS_SANDBOX_MODE` | `bool` | `True` | True = sandbox host; False = production (real money) |
| `LIVE_TRADING_ENABLED` | `bool` | `False` | Master kill-switch. False = all survivors become shadow rows |
| `MAX_MARGIN_UTILIZATION_PCT` | `float` (0,1] | `0.50` | Hard ceiling on portfolio margin usage |
| `MAX_DRAWDOWN_PCT` | `float` (0,1] | `0.10` | Equity drawdown that latches the killswitch permanently |
| `DATABASE_URL` | `str` | `sqlite+aiosqlite:///./etrader_autotrader.db` (overridden to Postgres in `.env`) | Async SQLAlchemy URL |
| `SANDBOX_STUB_BALANCE_USD` | `Decimal \| None` | `None` | Sandbox-only balance stub. See Section 9. |
| `EXIT_STOP_LOSS_BPS` | `int \| None` | `None` | Close on unrealized loss exceeding this many bps. Also used by the entry strategy's risk-based sizing formula |
| `EXIT_TAKE_PROFIT_BPS` | `int \| None` | `None` | Close on unrealized gain exceeding this many bps |
| `EXIT_TIME_STOP_SECONDS` | `int \| None` | `60` | Close after this many seconds open |
| `BANKROLL_RISK_PER_TRADE_PCT` | `float` (0, 0.10] | `0.01` | Fraction of margin BP risked per trade by the entry strategy's sizing formula. 1% = 0.01 |
| `MAX_NOTIONAL_PER_TRADE_USD` | `Decimal` (>0) | `10000.0000` | Hard cap on single-trade notional. Applied after risk-based sizing |
| `USE_PAPER_BROKER` | `bool` | `False` | True = inject `PaperBroker` (live Yahoo quotes, internal cash + positions ledger) instead of `EtradeClient`. See Section 9 |

### Current `.env` operational mode (as of last known state)

- `IS_SANDBOX_MODE=true`
- `LIVE_TRADING_ENABLED=true` (orders go to sandbox stub, not real broker)
- `SANDBOX_STUB_BALANCE_USD=100000`
- `EXIT_TIME_STOP_SECONDS=60` (default)
- `EXIT_STOP_LOSS_BPS=None` (disabled — sandbox quotes are static)
- `EXIT_TAKE_PROFIT_BPS=None` (disabled — same reason)

---

## 11. Background tasks (lifespan-managed)

Created in `app/main.py:lifespan()`:

| Task name | What it does | Always running? |
|---|---|---|
| `autotrader_entry_loop` | Calls `_run_entry_cycle()` every ~60s (pre-trade cascade) | Yes |
| `autotrader_exit_loop` | Calls `_run_exit_cycle()` every ~5s (time-stop driver) | Yes |
| `outcome_tracker_poll_loop` | Aggregates closed trades into cohort metrics every 5 min | Yes |
| `drawdown_monitor_loop` | Polls `broker.get_balance()` every 60s; feeds equity to `DrawdownManager`; signals `autotrader.request_stop()` on killswitch latch | Yes |
| `asyncio_loop_watchdog` | Measures event-loop scheduling lag every 1s; emits a WARNING with `lag_seconds`, cumulative slip count, and active-task snapshot when lag ≥ 500 ms | Yes |
| `bankroll_sweep_loop` | Writes a `bankroll_snapshots` row at startup and every 24h thereafter; captures NAV, settled cash, and broker-reported open-positions value for the compounding curve and ghost-fund detection | Yes |
| `synthetic_fill_loop` | Scans for `STUB-` SUBMITTED rows older than 3s, marks them FILLED | Only when sandbox stub is active |

A single `autotrader.request_stop()` call sets the shared `_stop_event`
that both the entry and exit loops watch — one stop signal drains
both. See §8 for the forensic justification for splitting them.

Shutdown order (LIFO via `AsyncExitStack`):
1. `_shutdown_named_tasks`: signal stop on AutoTrader (drains entry + exit loops via shared stop_event) and OutcomeTracker, wait up to 30s for all three to complete
2. `_shutdown_drawdown_monitor`: cancel drawdown_task
3. (optional) `_shutdown_drawdown_monitor`: cancel synthetic_fill_task
4. `broker.__aexit__`: close httpx pool
5. `engine.dispose`: release DB connections

---

## 12. HTTP surface

| Route | Method | Returns | Purpose |
|---|---|---|---|
| `/` | GET | HTML | Dashboard shell (HTMX polling) |
| `/partials/dashboard` | GET | HTML fragment | Every 5s HTMX refresh — all cards |
| `/health` | GET | `{"status":"ok","killswitch_tripped":bool}` | Liveness + killswitch |
| `/static/...` | GET | static files | CSS + htmx.min.js |
| `/docs` | GET | Swagger UI | FastAPI-generated |

The UI is **strictly read-only**. No POST/PUT/DELETE endpoints exist.
Trading state changes only via the background tasks. If asked to add
"a button that does X", first negotiate: writes-from-the-UI need a
forensic audit trail design.

---

## 13. Known gaps / not yet implemented

If asked "why doesn't X work?", check this list first:

1. **Production order placement.** Live orders require E\*TRADE's
   two-step `PreviewOrder` → `PlaceOrder` flow. `place_order()` skips
   preview. There's a `NOTE` comment in `etrade_client.py:211` flagging
   this. Sandbox stub bypasses real placement anyway, so this gap is
   hidden until production cutover.

2. **Async fill polling for real broker.** When real production orders
   are submitted, fills come back asynchronously. The codebase has no
   background poller that queries `broker.get_order_status()` and
   transitions SUBMITTED → FILLED. The `synthetic_fill_loop` only
   handles stub rows.

3. **Partial fills / partial closes.** Full position only.

4. **Multiple entries per symbol** (pyramiding). The
   `already_in_position` gate prevents this in the entry cascade.

5. **Quote and positions sandbox stubs.** `get_quote` and
   `get_positions` still hit E\*TRADE, so sandbox runs need fresh
   OAuth tokens.

6. **Exit shadow rows.** When `LIVE_TRADING_ENABLED=false` for exits,
   the current code logs INFO but does not write a shadow row for the
   skipped close. The position stays FILLED.

7. **Pdt enforcement on closes.** Skipped (correctly — closes don't
   trigger PDT classification).

8. **Tests for the exit cascade.** `tests/test_bracket_exit.py` does
   not exist. `_evaluate_exits`/`_submit_close` in AutoTrader have no
   tests. The original entry-side test coverage in `tests/` is intact.

9. **No production fees / commissions modeled.** Realized P&L is
   gross of fees.

10. **Halt detection is coarse.** `_is_halt_response()` greps for
    `"halt"` in response JSON. Per-endpoint refinement is acceptable
    tech debt.

---

## 14. Running the application

### One-time setup
```powershell
docker compose up -d                                                # Postgres :5434
py -3.14 -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
.venv\Scripts\python.exe -m alembic upgrade head
copy .env.example .env                                              # then fill in OAuth keys
.venv\Scripts\python.exe scripts\etrade_auth.py --sandbox          # interactive PIN flow
# paste the printed ACCESS_TOKEN / SECRET / ACCOUNT_ID_KEY into .env
```

### Each run
```powershell
.venv\Scripts\python.exe run.py             # 127.0.0.1:8001 default
.venv\Scripts\python.exe run.py --port 8002 # alt port
```

### Daily OAuth ritual
E\*TRADE sandbox access tokens expire at midnight Eastern (or ~2hr
idle). Each trading morning, re-run `scripts\etrade_auth.py --sandbox`
and replace `ETRADE_ACCESS_TOKEN` / `ETRADE_ACCESS_SECRET` in `.env`.

### Inspecting state
```powershell
docker exec -it etrader_autotrader_postgres psql -U etrader -d etrader_autotrader
```

Useful queries:

```sql
-- Status counts
SELECT status, COUNT(*) FROM trades GROUP BY status ORDER BY COUNT(*) DESC;

-- Recent closed trades + P&L
SELECT id, symbol, side, fill_price_usd, exit_price_usd, realized_pnl_usd, closed_at
FROM trades WHERE status='closed' ORDER BY closed_at DESC LIMIT 20;

-- Shadow-block reasons (cascade rejection histogram)
SELECT shadow_block_reason, COUNT(*) FROM trades
WHERE status='shadow_blocked'
GROUP BY shadow_block_reason ORDER BY COUNT(*) DESC;

-- Per-strategy stats
SELECT
  strategy_tag,
  COUNT(*) FILTER (WHERE status='closed') AS closed,
  COUNT(*) FILTER (WHERE status='filled') AS open,
  COUNT(*) FILTER (WHERE status='shadow_blocked') AS shadow,
  SUM(realized_pnl_usd) FILTER (WHERE status='closed') AS realized_pnl_usd
FROM trades GROUP BY strategy_tag;

-- Exit reasons (drill into decision_inputs JSONB)
SELECT
  decision_inputs->'exit'->>'exit_reason' AS exit_reason,
  COUNT(*) AS n,
  SUM(realized_pnl_usd) AS pnl_usd
FROM trades WHERE status='closed'
GROUP BY decision_inputs->'exit'->>'exit_reason';
```

### Running the tests

```powershell
.venv\Scripts\python.exe -m pytest tests/
```

Tests run against the **live Postgres container**, specifically a
dedicated `etrader_autotrader_test` database that
`tests/conftest.py` creates on first run (separate from
`etrader_autotrader` so per-test `TRUNCATE` never touches production
audit data).

If Postgres is unreachable on port 5434, DB-dependent tests
(`test_main`, `test_drawdown_manager`, `test_outcome_tracker`) are
**skipped** with a clear message — pure-unit tests
(`test_baseline_momentum`, `test_strategy_aggregator`,
`test_market_data`, `test_etrade_client`) still run.

The conftest uses `Base.metadata.create_all` for schema setup, not
alembic — alembic-verification is a separate concern. Per-test
isolation: `TRUNCATE … RESTART IDENTITY CASCADE` before every test
that depends on the `test_engine` / `test_session_factory` fixtures.

Override the test DB target via `TEST_DATABASE_URL` (useful for
pointing CI at a different Postgres host).

---

## 15. Sandbox-versus-production reality check

Numbers seen in the audit log under the current sandbox stub setup are
**not** an evaluation of the strategy's alpha. The E\*TRADE sandbox
returns static, deterministic quote data for every symbol:

```
ask=$579.73, bid=$574.04, last=$577.51   (same for SPY/QQQ/IWM/everything)
```

So:

- Every long entry pays $579.73.
- Every long exit sells into $574.04.
- Every closed trade realizes exactly `-$56.90` (10 shares × spread).
- Win rate is mechanically 0/N; σ of P&L is exactly 0.

This is fine — it validates the **mechanics** (cascade, gates, fills,
closes, P&L computation, audit log integrity). It does not validate
the **signal**.

True signal evaluation requires either:
- **Path B**: production OAuth keys + tiny budget + real quotes
  (real money, real risk).
- **Path C**: implement a `PaperBroker` that synthesizes fills against
  a real market-data source (Yahoo / IEX / Polygon free tier). This
  is a deferred ~300–500 LOC effort and the right answer for serious
  strategy iteration.

---

## 16. Common LLM-assist tasks

If asked any of the following, here's the answer pattern:

### "Why are all trades shadow_blocked with reason X?"

Look up X in this map:

| Reason | What it means | Where to investigate |
|---|---|---|
| `buying_power` | `quantity * intent_price > balance.margin_buying_power_usd` | `auto_trader.py:296` — check the broker's balance vs the strategy's quantity |
| `margin_cap` | Projected utilization would exceed `MAX_MARGIN_UTILIZATION_PCT` | `auto_trader.py:308` |
| `pdt_rule` | Account is under $25k and would exceed 3 day-trades in 5 business days | `pdt_compliance.py` — note that **the sandbox stub gives $100k notional but PDT counts trade frequency, not balance** |
| `already_in_position` | A FILLED row exists for this symbol already | `auto_trader.py` — open the symbol elsewhere first |
| `live_trading_disabled` | `LIVE_TRADING_ENABLED=false` in `.env` | Flip the flag in `.env` (production: be careful) |

### "Why are no trades filling?"

Walk down this checklist:
1. Is `LIVE_TRADING_ENABLED=true`? If false, expect `shadow_blocked` with `reason='live_trading_disabled'`.
2. Is `SANDBOX_STUB_BALANCE_USD` set? If unset in sandbox, expect every trade `shadow_blocked` with `reason='buying_power'` (sandbox returns $0).
3. Is `synthetic_fill_loop` running? Check lifespan logs for `synthetic_fill_loop_started`.
4. Has the OAuth token expired? Check for 401s in the logs from `/v1/market/quote/*` calls.

### "Why doesn't /partials/dashboard work?"

- Check the port (default 8001).
- Check that the app was launched via `run.py`, not via `uvicorn` (Section 7).
- The cycle that builds the partial reads `app.state.drawdown.state()` — if DrawdownManager isn't initialized, /partials/dashboard 500s.

### "Add a new strategy"

Follow [app/strategies/baseline_momentum.py](app/strategies/baseline_momentum.py)
as the template. The Protocol is `StrategyInterface.generate_candidates()`.
Register the new strategy in `app/main.py`'s lifespan by adding it to
the `StrategyAggregator(strategies=[...])` list.

### "Add a new exit condition"

Either:
- Add a new branch in `BracketExitStrategy._evaluate_position()` for
  a new condition that shares the stop/target/time-stop frame.
- Or implement a separate `ExitStrategyInterface` class and add it to
  the `ExitAggregator(strategies=[...])` list in `app/main.py`.

### "Add a new column to trades"

1. Add the field to the ORM in `app/models/trades.py`.
2. Generate a migration: `.venv\Scripts\python.exe -m alembic revision -m "add foo column"`.
3. Edit the migration's `upgrade()` and `downgrade()`.
4. Respect the unit-suffix conventions (Section 5.3).
5. Wire the field through `_build_trade_row()` in `auto_trader.py` if
   it should be populated at intent time.

### "Why is the UI returning {"detail":"Not Found"}?"

`/` returns the dashboard. `/{anything_else_unmapped}` returns 404.
The user is hitting the FastAPI default 404 handler. See Section 12
for the actual routes.

---

## 17. Decision log (non-obvious choices and why)

These choices have already been made; revisit only with strong cause.

| Choice | Rationale |
|---|---|
| psycopg 3 (not asyncpg) | asyncpg has no Python 3.14 binary wheels; would require MSVC Build Tools to compile from source |
| SelectorEventLoop on Windows | psycopg 3 async refuses to run on ProactorEventLoop |
| `loop_factory=` (not policies) | `set_event_loop_policy()` deprecated in 3.14, removed in 3.16 |
| `run.py` wrapper instead of `uvicorn` CLI | uvicorn 0.39 hardcodes ProactorEventLoop on Windows; the wrapper bypasses it |
| Postgres (not SQLite) for runtime | The model uses `JSONB` (Postgres-specific) for `decision_inputs` indexed key-level queries |
| Bundled HTMX (not CDN) | Survives offline / restricted-network development |
| Single worker mandatory | Drawdown peak, killswitch latch, OutcomeTracker cache are all in-process |
| Stub balance gated on `IS_SANDBOX_MODE` | Defense-in-depth so a misconfigured production deploy can't accidentally bypass the buying-power gate |
| One row per round-trip (not two) | Schema designed with separate `entry_price_usd` / `fill_price_usd` / `exit_price_usd` columns and `realized_pnl_usd` for the closed state — joining open/close rows would lose this co-location |
| Exit data-quality gate skips risk checks | A close doesn't consume buying power and the "already in position" property is REQUIRED for a close, not an obstacle |
| Synchronous synthetic close fills (vs async) | Closes terminate the row's lifecycle; settling in the same cycle keeps P&L calculation atomic |

---

## 18. What this codebase deliberately is NOT

- Not multi-user. Single operator, single account.
- Not multi-tenant.
- Not horizontally scalable.
- Not a backtesting harness (use a separate tool for that).
- Not a paper-trading framework (would need Path C above).
- Not a high-frequency system (60s cycle interval, single-threaded).
- Not a strategy library. `baseline_momentum_v1` is intentionally
  minimal — its purpose is to exercise the pipeline, not to be alpha-positive.

---

## 19. Glossary

| Term | Meaning |
|---|---|
| **Cascade** | The pre-trade pipeline: data-quality gates → risk gates → submit-or-shadow |
| **Shadow trade** | A trade that survived signal generation but was rejected by a risk gate, OR that ran while `LIVE_TRADING_ENABLED=false`. Written to the audit log with `status='shadow_blocked'` |
| **Killswitch** | The latching drawdown circuit-breaker in `DrawdownManager`. Once tripped, requires explicit operator re-arming — no auto-recovery |
| **Cohort** | A bucket of trades grouped by `(strategy_tag, security_type, side)` for empirical win-rate computation |
| **Counterfactual** | A trade that didn't happen but we recorded a full audit row for, so post-mortem can compute "what would have been" |
| **Round-trip** | One open + one close. The schema is round-trip-per-row |
| **Stub** | The sandbox-only synthetic-broker layer (Section 9) |
| **PDT** | Pattern Day Trader — SEC rule limiting <$25k margin accounts to 3 day trades / 5 business days |
| **bps** | Basis points. 100 bps = 1% |

---

## 20. Pointers for further reading inside this repo

- Entry strategy template: [app/strategies/baseline_momentum.py](app/strategies/baseline_momentum.py)
- Exit strategy template: [app/strategies/bracket_exit.py](app/strategies/bracket_exit.py)
- Cascade reference implementation: [app/services/auto_trader.py](app/services/auto_trader.py) (search `_pre_trade_checks`, `_evaluate_exits`)
- Audit schema: [app/models/trades.py](app/models/trades.py)
- Forensic settings catalog: [app/core/config.py](app/core/config.py)
- Sandbox stub source: [app/services/etrade_client.py](app/services/etrade_client.py) (search `IS_SANDBOX_MODE`)
- Synthetic fill loop: [app/services/synthetic_fill.py](app/services/synthetic_fill.py)
- UI route handler: [app/web/routes.py](app/web/routes.py)
- UI templates: [app/templates/](app/templates/)
- OAuth handshake script: [scripts/etrade_auth.py](scripts/etrade_auth.py)

---

*This document is the LLM-facing context surface. If anything here
diverges from the actual code, the code is canonical. When in doubt,
read [app/main.py](app/main.py) — its docstring covers the lifespan
and initialization order in detail.*
