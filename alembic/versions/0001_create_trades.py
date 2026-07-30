"""create trades table

Revision ID: 0001_create_trades
Revises:
Create Date: 2026-05-03

This is the initial migration for the E*TRADE auto-trader audit spine.
The `trades` table is append-and-update only; downgrade is provided for
completeness but should never be run against a database that has accepted
real trades (it would destroy the audit log).
"""
from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


# revision identifiers, used by Alembic.
revision: str = "0001_create_trades"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


SECURITY_TYPE_ENUM = sa.Enum("equity", "option", name="security_type_enum")
SIDE_ENUM = sa.Enum("long", "short", name="trade_side_enum")
STATUS_ENUM = sa.Enum(
    "pending",
    "shadow_blocked",
    "submitted",
    "filled",
    "closed",
    "cancelled",
    "rejected",
    "error",
    name="trade_status_enum",
)


def upgrade() -> None:
    op.create_table(
        "trades",
        sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True, nullable=False),
        sa.Column("order_id", sa.String(64), nullable=False),
        sa.Column("broker_order_id", sa.String(64), nullable=True),
        sa.Column("symbol", sa.String(32), nullable=False),
        sa.Column("security_type", SECURITY_TYPE_ENUM, nullable=False),
        sa.Column(
            "side",
            SIDE_ENUM,
            nullable=False,
            comment="POSITION side: 'long' or 'short'. NEVER 'buy'/'sell'.",
        ),
        sa.Column("quantity_shares", sa.Numeric(18, 4), nullable=True),
        sa.Column("quantity_contracts", sa.Numeric(18, 4), nullable=True),
        sa.Column("entry_price_usd", sa.Numeric(18, 4), nullable=True),
        sa.Column("fill_price_usd", sa.Numeric(18, 4), nullable=True),
        sa.Column("exit_price_usd", sa.Numeric(18, 4), nullable=True),
        sa.Column("realized_pnl_usd", sa.Numeric(18, 4), nullable=True),
        sa.Column("shadow_block_reason", sa.Text(), nullable=True),
        sa.Column("status", STATUS_ENUM, nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
            comment="UTC. INSERT timestamp.",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
            comment="UTC. UPDATE timestamp.",
        ),
        sa.Column(
            "submitted_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="UTC. Order leaves our process for E*TRADE.",
        ),
        sa.Column(
            "filled_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="UTC. Entry leg filled.",
        ),
        sa.Column(
            "closed_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="UTC. Closing leg filled.",
        ),
        sa.UniqueConstraint("order_id", name="uq_trades_order_id"),
        sa.CheckConstraint(
            "(security_type = 'equity'  AND quantity_shares    IS NOT NULL AND quantity_contracts IS NULL) OR "
            "(security_type = 'option'  AND quantity_contracts IS NOT NULL AND quantity_shares    IS NULL)",
            name="ck_trades_quantity_unit_matches_security_type",
        ),
    )
    op.create_index("ix_trades_order_id", "trades", ["order_id"])
    op.create_index("ix_trades_symbol_status", "trades", ["symbol", "status"])
    op.create_index("ix_trades_broker_order_id", "trades", ["broker_order_id"])
    op.create_index("ix_trades_created_at", "trades", ["created_at"])


def downgrade() -> None:
    op.drop_index("ix_trades_created_at", table_name="trades")
    op.drop_index("ix_trades_broker_order_id", table_name="trades")
    op.drop_index("ix_trades_symbol_status", table_name="trades")
    op.drop_index("ix_trades_order_id", table_name="trades")
    op.drop_table("trades")

    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        STATUS_ENUM.drop(bind, checkfirst=True)
        SIDE_ENUM.drop(bind, checkfirst=True)
        SECURITY_TYPE_ENUM.drop(bind, checkfirst=True)
