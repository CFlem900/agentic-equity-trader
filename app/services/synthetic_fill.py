"""
Synthetic fill loop — sandbox-only background task that transitions
SUBMITTED rows with stub broker_order_ids to FILLED.

Why this exists
---------------
The E*TRADE sandbox does not implement order endpoints — every call to
/orders/preview.json and /orders/place.json returns HTTP 500 with
`code:100, "service not currently available"` (confirmed empirically
2026-05-20). To exercise the SUBMITTED → FILLED transition and the
forensic audit-spine code path without going to production, sandbox
runs use a two-part stub:

  1. EtradeClient.place_order short-circuits to a synthetic OrderResult
     with a 'STUB-' broker_order_id.
  2. THIS loop scans for those rows and synthesizes their fills.

Fill model (Phase 1)
--------------------
Optimistic — fill_price_usd = entry_price_usd. No slippage, no partial
fills, no rejections, no latency variance beyond `fill_delay_seconds`.
Strictly for exercising the row-transition code path and surfacing
FILLED open positions in the UI. NOT a substitute for a real paper-
broker that uses live quotes; for that, see the broker_protocol
abstraction and Path C (paper broker) in the project briefing.

Gating
------
This task is created in app/main.py's lifespan ONLY when
`IS_SANDBOX_MODE=true AND SANDBOX_STUB_BALANCE_USD is not None`. It is
unreachable in production.

Failure policy
--------------
Same shape as drawdown_monitor_loop: any exception during an iteration
is logged at WARNING and the loop continues. asyncio.CancelledError
propagates for graceful shutdown. A failed iteration must not crash
the trading process — the audit log will simply lag until the next
successful poll.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.trades import Trade, TradeStatus


_LOG = logging.getLogger(__name__)


async def synthetic_fill_loop(
    *,
    session_factory: async_sessionmaker[AsyncSession],
    poll_interval_seconds: float = 3.0,
    fill_delay_seconds: float = 3.0,
    logger: logging.Logger | None = None,
) -> None:
    """Background task: every poll_interval_seconds, scan for stub
    SUBMITTED rows older than fill_delay_seconds and mark them FILLED.

    A trade qualifies for a synthetic fill when ALL of:
      - status == SUBMITTED
      - broker_order_id starts with 'STUB-'
      - submitted_at is at least fill_delay_seconds in the past
    """
    log = logger or _LOG
    log.info(
        "synthetic_fill_loop_started poll_interval_seconds=%.1f "
        "fill_delay_seconds=%.1f",
        poll_interval_seconds, fill_delay_seconds,
    )
    while True:
        try:
            cutoff = datetime.now(tz=timezone.utc) - timedelta(
                seconds=fill_delay_seconds
            )
            filled_ids: list[int] = []
            async with session_factory() as session:
                stmt = (
                    select(Trade)
                    .where(Trade.status == TradeStatus.SUBMITTED)
                    .where(Trade.broker_order_id.like("STUB-%"))
                    .where(Trade.submitted_at.is_not(None))
                    .where(Trade.submitted_at <= cutoff)
                )
                result = await session.execute(stmt)
                rows = list(result.scalars())

                fill_time = datetime.now(tz=timezone.utc)
                for row in rows:
                    row.status = TradeStatus.FILLED
                    row.fill_price_usd = row.entry_price_usd
                    row.filled_at = fill_time
                    filled_ids.append(row.id)

                if filled_ids:
                    await session.commit()
                    log.info(
                        "synthetic_fill_loop_filled n=%d ids=%s",
                        len(filled_ids), filled_ids,
                    )
        except asyncio.CancelledError:
            raise
        except Exception:
            log.warning(
                "synthetic_fill_loop_iteration_failed", exc_info=True,
            )

        await asyncio.sleep(poll_interval_seconds)
