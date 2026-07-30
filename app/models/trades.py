"""
Trade audit log — the forensic spine of the auto-trader.

Every intent-to-trade, every shadow block, every fill, and every exit is
written here. Rows are append-and-update (via `status` transitions); rows
are NEVER deleted. Reconciliation against E*TRADE statements joins on
`broker_order_id`.

Conventions enforced in this module
-----------------------------------
* `side` stores POSITION side ("long"/"short"), NOT order action.
* All timestamps are UTC and timezone-aware (`DateTime(timezone=True)`).
* All price columns end in `_usd` and are `Numeric(18, 4)` Decimals.
* Quantity columns end in `_shares` (equity) or `_contracts` (option);
  exactly one is populated per row, enforced by a CHECK constraint.
"""
from __future__ import annotations

import enum
from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    Enum as SAEnum,
    Index,
    JSON,
    Numeric,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    """Declarative base for all ORM models in the auto-trader."""


# ──────────────────────────────────────────────────────────────────────────
# Enums
# ──────────────────────────────────────────────────────────────────────────
class SecurityType(str, enum.Enum):
    EQUITY = "equity"
    OPTION = "option"


class Side(str, enum.Enum):
    """Position side. CONVENTION: this column stores 'long' or 'short' —
    the *position intent*. It does NOT store 'buy' / 'sell'. Order actions
    (buy/sell) are derived: long-open=buy, long-close=sell,
    short-open=sell, short-close=buy. Storing position side keeps
    reconciliation symmetric for short trades."""

    LONG = "long"
    SHORT = "short"


class TradeStatus(str, enum.Enum):
    PENDING = "pending"                # intent recorded, not yet sent to broker
    SHADOW_BLOCKED = "shadow_blocked"  # pre-trade gate rejected
    SUBMITTED = "submitted"            # sent to E*TRADE, awaiting fill
    FILLED = "filled"                  # entry filled
    CLOSED = "closed"                  # exit filled, realized_pnl_usd populated
    CANCELLED = "cancelled"            # cancelled before fill
    REJECTED = "rejected"              # broker-side rejection
    ERROR = "error"                    # uncategorized failure (see logs)


# Currency precision: 18 total digits, 4 after the decimal. 4dp accommodates
# option pricing in fractional pennies (e.g., $0.0050) and is wide enough
# to never round during reconciliation. Using Decimal (via Numeric) avoids
# the float-drift class of bugs that would silently corrupt P&L.
USD_PRECISION = Numeric(18, 4)
QUANTITY_PRECISION = Numeric(18, 4)  # supports fractional shares


# ──────────────────────────────────────────────────────────────────────────
# Trade
# ──────────────────────────────────────────────────────────────────────────
class Trade(Base):
    __tablename__ = "trades"

    # Internal monotonic primary key. Independent of broker IDs (which can be
    # absent for shadow-blocked orders and may be reused across brokers).
    id: Mapped[int] = mapped_column(
        BigInteger, primary_key=True, autoincrement=True
    )

    # Our internal order ID, generated client-side at intent time so even
    # shadow-blocked orders have an ID. Unique across the lifetime of the DB.
    order_id: Mapped[str] = mapped_column(
        String(64), unique=True, nullable=False, index=True
    )

    # Assigned by E*TRADE on accept. NULL for shadow blocks and pre-submission
    # errors. NOT marked unique because brokers may recycle IDs across days.
    broker_order_id: Mapped[str | None] = mapped_column(
        String(64), nullable=True
    )

    symbol: Mapped[str] = mapped_column(String(32), nullable=False)

    # values_callable forces SQLAlchemy to send enum *values* (e.g. "equity")
    # rather than the default of enum *names* (e.g. "EQUITY"). The Postgres
    # enum type defined by alembic migration 0001 uses the lowercase values,
    # matching this project's forensic convention; without values_callable
    # every INSERT fails with `invalid input value for enum ...`.
    security_type: Mapped[SecurityType] = mapped_column(
        SAEnum(
            SecurityType,
            name="security_type_enum",
            values_callable=lambda enum_cls: [m.value for m in enum_cls],
        ),
        nullable=False,
    )

    # CONVENTION: 'long' or 'short' (position side). Never 'buy'/'sell'.
    # See the Side enum docstring above.
    side: Mapped[Side] = mapped_column(
        SAEnum(
            Side,
            name="trade_side_enum",
            values_callable=lambda enum_cls: [m.value for m in enum_cls],
        ),
        nullable=False,
        comment="POSITION side: 'long' or 'short'. NEVER 'buy'/'sell'.",
    )

    # Quantity in SHARES — populated when security_type='equity', NULL otherwise.
    quantity_shares: Mapped[Decimal | None] = mapped_column(
        QUANTITY_PRECISION, nullable=True
    )
    # Quantity in CONTRACTS — populated when security_type='option', NULL otherwise.
    quantity_contracts: Mapped[Decimal | None] = mapped_column(
        QUANTITY_PRECISION, nullable=True
    )

    # Pricing — all USD, 4dp.
    # `entry_price_usd`  : LIMIT/INTENT price at submission.
    # `fill_price_usd`   : actual broker fill price for the entry leg (NULL until filled).
    # `exit_price_usd`   : actual broker fill price for the close leg (NULL until closed).
    entry_price_usd: Mapped[Decimal | None] = mapped_column(USD_PRECISION, nullable=True)
    fill_price_usd: Mapped[Decimal | None] = mapped_column(USD_PRECISION, nullable=True)
    exit_price_usd: Mapped[Decimal | None] = mapped_column(USD_PRECISION, nullable=True)

    # Realized P&L in USD, signed (positive = profit). NULL until closed.
    # Stored rather than derived so each audit row is self-contained and
    # reconciliation does not require recomputing from prices/qty/fees.
    realized_pnl_usd: Mapped[Decimal | None] = mapped_column(USD_PRECISION, nullable=True)

    # Human-readable reason a pre-trade gate rejected this order. Examples:
    # "margin_cap_exceeded", "symbol_blocklist", "stale_quote_age_seconds".
    # NULL for any trade that was actually submitted to the broker.
    shadow_block_reason: Mapped[str | None] = mapped_column(Text, nullable=True)

    # Identifier of the signal source ("momentum_v3", "mean_reversion_5m",
    # "manual", "replay-2026-01-15"...). Mandatory for forensic attribution:
    # per-strategy hit rates and shadow-vs-live diffs are computed by
    # grouping trades on this column. Indexed for grouping speed.
    strategy_tag: Mapped[str | None] = mapped_column(
        String(64), nullable=True, index=True,
    )

    # Section 5.5 of the project briefing: every input to every trade
    # decision must be persisted. Strategies emit heterogeneous signal
    # vectors (z_score, volume_surge_pct, atr_multiple, ...) that can't
    # be strongly typed across all strategies, so we land them in a JSON
    # blob. Stored as JSONB on Postgres for indexed key-level queries
    # (e.g., decision_inputs->>'z_score' > '2.0'); falls back to
    # TEXT-encoded JSON on SQLite for dev parity.
    decision_inputs: Mapped[dict[str, Any] | None] = mapped_column(
        JSON().with_variant(JSONB(), "postgresql"),
        nullable=True,
    )

    status: Mapped[TradeStatus] = mapped_column(
        SAEnum(
            TradeStatus,
            name="trade_status_enum",
            values_callable=lambda enum_cls: [m.value for m in enum_cls],
        ),
        nullable=False,
        default=TradeStatus.PENDING,
    )

    # ── Timestamps — ALL UTC, timezone-aware ────────────────────────────
    # `timezone=True` so the DB stores the offset and we can never compare
    # a naive local datetime against a broker timestamp. server_default uses
    # the DB clock at INSERT/UPDATE time.

    # UTC. INSERT timestamp (intent recorded).
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
    # UTC. UPDATE timestamp; bumped on every row mutation.
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )
    # UTC. Stamped when the order leaves our process for E*TRADE.
    submitted_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # UTC. Stamped when E*TRADE confirms a fill on the entry leg.
    filled_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # UTC. Stamped when the closing leg fills.
    closed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    __table_args__ = (
        # Forensic invariant: each row carries its quantity in the unit
        # appropriate to its security_type, and not in the wrong unit.
        CheckConstraint(
            "(security_type = 'equity'  AND quantity_shares    IS NOT NULL AND quantity_contracts IS NULL) OR "
            "(security_type = 'option'  AND quantity_contracts IS NOT NULL AND quantity_shares    IS NULL)",
            name="ck_trades_quantity_unit_matches_security_type",
        ),
        # Common access patterns: open positions by symbol; broker
        # reconciliation lookup; chronological scans for daily reports.
        Index("ix_trades_symbol_status", "symbol", "status"),
        Index("ix_trades_broker_order_id", "broker_order_id"),
        Index("ix_trades_created_at", "created_at"),
    )

    def __repr__(self) -> str:
        qty = self.quantity_shares if self.quantity_shares is not None else self.quantity_contracts
        return (
            f"<Trade id={self.id} order_id={self.order_id} "
            f"{self.side.value} {qty} {self.symbol} "
            f"status={self.status.value}>"
        )
