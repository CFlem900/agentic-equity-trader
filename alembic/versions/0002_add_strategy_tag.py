"""add strategy_tag and decision_inputs to trades

Revision ID: 0002_add_strategy_tag
Revises: 0001_create_trades
Create Date: 2026-05-03
"""
from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB


revision: str = "0002_add_strategy_tag"
down_revision: Union[str, None] = "0001_create_trades"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


# JSONB on Postgres for indexed key-level queries; portable JSON elsewhere.
_DECISION_INPUTS_TYPE = sa.JSON().with_variant(JSONB(), "postgresql")


def upgrade() -> None:
    op.add_column(
        "trades",
        sa.Column(
            "strategy_tag",
            sa.String(64),
            nullable=True,
            comment="Identifier of the signal source — for per-strategy "
                    "performance attribution from the audit log.",
        ),
    )
    op.add_column(
        "trades",
        sa.Column(
            "decision_inputs",
            _DECISION_INPUTS_TYPE,
            nullable=True,
            comment="JSON blob of every input the strategy used at "
                    "decision time. Section 5.5: persist all decision "
                    "inputs so forensic attribution survives schema "
                    "evolution across strategies.",
        ),
    )
    op.create_index("ix_trades_strategy_tag", "trades", ["strategy_tag"])


def downgrade() -> None:
    op.drop_index("ix_trades_strategy_tag", table_name="trades")
    op.drop_column("trades", "decision_inputs")
    op.drop_column("trades", "strategy_tag")
