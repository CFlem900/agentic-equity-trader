"""
Read-only query helpers for the dashboard.

Every function in this module takes an AsyncSession and returns plain
data (dicts / dataclasses / list-of-dicts). No mutations, ever — the UI
is a window onto the audit spine, not a write surface. The trading loop
is the only writer.

Forensic note
-------------
"Today" is bounded by UTC midnight, not local midnight. Every timestamp
in the trades table is UTC tz-aware per the project's logging conventions,
so a UTC-anchored "today" window keeps the queries unambiguous regardless
of where the operator is sitting.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from sqlalchemy import case, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.trades import Trade, TradeStatus


# ──────────────────────────────────────────────────────────────────────────
# Result types
# ──────────────────────────────────────────────────────────────────────────
@dataclass(frozen=True)
class ShadowBlockRow:
    reason: str | None
    count: int


@dataclass(frozen=True)
class PositionRow:
    id: int
    symbol: str
    side: str
    quantity_shares: Decimal | None
    quantity_contracts: Decimal | None
    fill_price_usd: Decimal | None
    filled_at: datetime | None
    strategy_tag: str | None


@dataclass(frozen=True)
class PnlRow:
    symbol: str
    closed_count: int
    realized_pnl_usd: Decimal


@dataclass(frozen=True)
class StrategyStatsRow:
    strategy_tag: str | None
    closed: int
    shadow_blocked: int
    open: int
    realized_pnl_usd: Decimal


# ──────────────────────────────────────────────────────────────────────────
# Queries
# ──────────────────────────────────────────────────────────────────────────
async def recent_trades(
    session: AsyncSession, *, limit: int = 25,
) -> list[Trade]:
    """Last `limit` rows by created_at DESC, any status."""
    stmt = (
        select(Trade)
        .order_by(Trade.created_at.desc())
        .limit(limit)
    )
    result = await session.execute(stmt)
    return list(result.scalars())


async def shadow_block_summary(
    session: AsyncSession,
) -> list[ShadowBlockRow]:
    """Shadow-blocked trades grouped by reason, sorted by count DESC.
    Sorting by count matches the project's cascade-classification
    convention (most common rejection reasons first)."""
    stmt = (
        select(
            Trade.shadow_block_reason,
            func.count().label("n"),
        )
        .where(Trade.status == TradeStatus.SHADOW_BLOCKED)
        .group_by(Trade.shadow_block_reason)
        .order_by(func.count().desc())
    )
    result = await session.execute(stmt)
    return [
        ShadowBlockRow(reason=reason, count=n)
        for reason, n in result.all()
    ]


async def open_positions(session: AsyncSession) -> list[PositionRow]:
    """Trades with status='filled' (entry filled, exit not yet recorded)."""
    stmt = (
        select(Trade)
        .where(Trade.status == TradeStatus.FILLED)
        .order_by(Trade.filled_at.desc())
    )
    result = await session.execute(stmt)
    return [
        PositionRow(
            id=t.id,
            symbol=t.symbol,
            side=t.side.value,
            quantity_shares=t.quantity_shares,
            quantity_contracts=t.quantity_contracts,
            fill_price_usd=t.fill_price_usd,
            filled_at=t.filled_at,
            strategy_tag=t.strategy_tag,
        )
        for t in result.scalars()
    ]


async def today_pnl_by_symbol(session: AsyncSession) -> list[PnlRow]:
    """Today's realized P&L, grouped by symbol, UTC-anchored."""
    utc_midnight = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0,
    )
    stmt = (
        select(
            Trade.symbol,
            func.count().label("closed_count"),
            func.coalesce(
                func.sum(Trade.realized_pnl_usd), Decimal("0"),
            ).label("pnl_usd"),
        )
        .where(Trade.status == TradeStatus.CLOSED)
        .where(Trade.closed_at >= utc_midnight)
        .group_by(Trade.symbol)
        .order_by(func.sum(Trade.realized_pnl_usd).desc())
    )
    result = await session.execute(stmt)
    return [
        PnlRow(
            symbol=sym,
            closed_count=n,
            realized_pnl_usd=Decimal(str(pnl)) if pnl is not None else Decimal("0"),
        )
        for sym, n, pnl in result.all()
    ]


async def strategy_stats(session: AsyncSession) -> list[StrategyStatsRow]:
    """Lifetime per-strategy counts + realized P&L."""
    closed = case((Trade.status == TradeStatus.CLOSED, 1), else_=0)
    shadow = case((Trade.status == TradeStatus.SHADOW_BLOCKED, 1), else_=0)
    open_ = case((Trade.status == TradeStatus.FILLED, 1), else_=0)
    pnl_when_closed = case(
        (Trade.status == TradeStatus.CLOSED, Trade.realized_pnl_usd),
        else_=Decimal("0"),
    )

    stmt = (
        select(
            Trade.strategy_tag,
            func.sum(closed).label("closed"),
            func.sum(shadow).label("shadow_blocked"),
            func.sum(open_).label("open"),
            func.coalesce(
                func.sum(pnl_when_closed), Decimal("0"),
            ).label("realized_pnl_usd"),
        )
        .group_by(Trade.strategy_tag)
        .order_by(Trade.strategy_tag)
    )
    result = await session.execute(stmt)
    return [
        StrategyStatsRow(
            strategy_tag=tag,
            closed=int(closed_n or 0),
            shadow_blocked=int(shadow_n or 0),
            open=int(open_n or 0),
            realized_pnl_usd=Decimal(str(pnl)) if pnl is not None else Decimal("0"),
        )
        for tag, closed_n, shadow_n, open_n, pnl in result.all()
    ]


async def trade_counts_by_status(
    session: AsyncSession,
) -> dict[str, int]:
    """Total row count grouped by status — fast sanity summary."""
    stmt = (
        select(Trade.status, func.count())
        .group_by(Trade.status)
    )
    result = await session.execute(stmt)
    return {row[0].value: int(row[1]) for row in result.all()}
