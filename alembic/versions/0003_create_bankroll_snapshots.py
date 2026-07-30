"""create bankroll_snapshots table

Revision ID: 0003_create_bankroll_snapshots
Revises: 0002_add_strategy_tag
Create Date: 2026-05-21

Adds the daily-equity-snapshot time series used by:
  - the compounding-curve analytics (equity vs time)
  - the ghost-fund leak detector (cash vs settled_cash divergence)
  - per-trade sizing reconciliation (what bankroll did the strategy
    actually see when this trade fired?)

The table is INSERT-only in normal operation; the bankroll_sweep_loop
in app/main.py writes one row at startup and one per snapshot interval
(default 24 hours). Downgrade is provided for completeness but should
never be run against a DB carrying real account history — it destroys
the equity curve.
"""
from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = "0003_create_bankroll_snapshots"
down_revision: Union[str, None] = "0002_add_strategy_tag"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "bankroll_snapshots",
        sa.Column("id", sa.BigInteger(), primary_key=True, autoincrement=True, nullable=False),
        sa.Column(
            "snapshot_time",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
            comment="UTC. When bankroll_sweep_loop took the snapshot.",
        ),
        sa.Column(
            "total_equity_usd",
            sa.Numeric(18, 4),
            nullable=False,
            comment="Account NAV at snapshot time (mirrors Balance.account_value_usd).",
        ),
        sa.Column(
            "settled_cash_usd",
            sa.Numeric(18, 4),
            nullable=False,
            comment="Cleared/settled cash tradeable under cash-account rules "
                    "(mirrors Balance.cash_buying_power_usd, NOT Balance.cash_usd).",
        ),
        sa.Column(
            "open_positions_value_usd",
            sa.Numeric(18, 4),
            nullable=False,
            comment="Sum of market_value_usd across open positions at snapshot time.",
        ),
    )
    op.create_index(
        "ix_bankroll_snapshots_snapshot_time",
        "bankroll_snapshots",
        ["snapshot_time"],
    )


def downgrade() -> None:
    op.drop_index("ix_bankroll_snapshots_snapshot_time", table_name="bankroll_snapshots")
    op.drop_table("bankroll_snapshots")
