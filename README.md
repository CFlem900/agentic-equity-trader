# Agentic Equity Trader

[![CI](https://github.com/CFlem900/agentic-equity-trader/actions/workflows/ci.yml/badge.svg)](https://github.com/CFlem900/agentic-equity-trader/actions/workflows/ci.yml)

A single-user autonomous equity-trading system that connects to E\*TRADE via OAuth 1.0a, runs a configurable multi-stage strategy cascade every ~60 seconds, and persists **every decision** — intent, shadow block, fill, exit, realized P&L — to a Postgres audit log. Designed so that any trade (or refusal to trade) can be reconstructed after the fact.

> **Disclaimer:** personal research project, published as a portfolio piece — educational use only, not investment advice, use at your own risk. Not affiliated with or endorsed by E\*TRADE; the name refers only to the brokerage API it integrates with. No credentials are included, the live-trading kill-switch defaults to off, and the git history was squashed during sanitization of the private working repo.

## Design principles

- **Forensic-first persistence** — the audit log is the product. Every pipeline stage writes its decision and reasoning to Postgres before acting; "why did it (not) trade at 10:42?" is always answerable with a query.
- **Fail-closed everywhere** — stale quotes, $0 buying power, halted symbols, or any ambiguous broker signal halts trading rather than proceeding. The live-trading kill-switch (`LIVE_TRADING_ENABLED=false`) is the default.
- **Shadow mode as a pipeline stage** — with live trading disabled, the full cascade still runs end-to-end and records the trades it *would* have placed as shadow rows, so strategy changes are measurable before they risk capital.
- **Load-bearing conventions** — documented invariants the schema enforces: position `side` (`long`/`short`) is distinct from order action, all timestamps are tz-aware UTC, column suffixes (`_usd`, `_shares`) encode units, and all configuration flows through one validated `Settings` class (`extra="forbid"` — unknown env keys fail boot).
- **Single-worker invariant** — trading-loop state, drawdown peak tracking, and the kill-switch latch are in-process by design; the app declares and enforces `workers=1`.

Every setting in [app/core/config.py](app/core/config.py) carries a block comment with its *forensic justification* — why the knob exists and what incident or constraint motivated it.

## Architecture

```
run.py (Windows-safe event-loop bootstrap)
  └── FastAPI app (workers=1)
        ├── strategy cascade (~60s cycle): screeners → risk gates → sizing
        ├── background tasks: drawdown monitor, sandbox fill simulator
        ├── OAuth 1.0a signed E*TRADE client (quotes, balances, orders)
        └── Postgres audit log (SQLAlchemy async + psycopg3, Alembic migrations)
```

[AGENTS.md](AGENTS.md) is the deep-dive context document: repository layout, conventions, and the reasoning behind each invariant.

## Stack

Python 3.14 · FastAPI · SQLAlchemy 2 async + psycopg 3 · Alembic · HTMX UI · Postgres (Docker) · OAuth 1.0a request signing.

## Running it — no broker account needed

The paper broker runs the full cascade on live Yahoo quotes with an internal cash/positions ledger, so you can see the system work without any E\*TRADE credentials:

```bash
docker compose up -d          # local Postgres on :5434
cp .env.example .env          # then set: USE_PAPER_BROKER=true, SANDBOX_STUB_BALANCE_USD=100000
python run.py                 # dashboard at http://localhost:8001
```

For the real E\*TRADE path (sandbox or live), fill in the consumer keys in `.env` and mint the daily access tokens:

```bash
python scripts/etrade_auth.py --sandbox
python run.py
```

`run.py` exists because psycopg3 async requires the `SelectorEventLoop` on Windows while uvicorn hardcodes `ProactorEventLoop` — the launcher constructs the loop explicitly. The comment at the top of the file documents the incompatibility chain.

## Tests

```bash
pytest tests/
```

Covers the risk gates, sizing math, fail-closed paths, and the sandbox fill simulator.
