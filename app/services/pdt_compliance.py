"""
Pattern Day Trader (PDT) compliance checker.

The PDT rule (FINRA Rule 4210) flags any account that executes 4 or more
day-trades within a rolling 5-business-day window. For accounts under
$25,000 equity, the 4th day-trade triggers a 90-day restriction.

This module implements a fail-closed PDT checker: it counts day-trades
in the window and reports True if a NEW day-trade right now would push
us to the 4th. The cascade calls `would_violate_pdt()` and rejects the
candidate (`DROP_PDT_RULE`) when it returns True.

Conservative simplifications (Phase 1)
--------------------------------------
* The 5-business-day window is approximated as 7 calendar days. 7 days
  always contains at least 5 business days, so the window is slightly
  over-inclusive (counts day-trades from up to 6 business days ago around
  holidays). Fail-closed: better to over-count than miss one — a 90-day
  broker freeze is a catastrophic operational failure.
* "Same day" uses US/Eastern (the SEC reference timezone, and where
  E*TRADE resets its PDT counters). Day-bucketing happens in Python so
  we get correct ET semantics without dialect-specific SQL.
* Account-equity gating ($25k threshold for unrestricted day-trading) is
  NOT applied — we reject the 4th day-trade for ALL accounts. Stricter
  than the regulation requires; relaxed only when we trust the equity
  polling implicitly.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.trades import Trade, TradeStatus


_US_EASTERN = ZoneInfo("America/New_York")


class PDTComplianceChecker:
    """Counts recent day-trades and exposes whether a new trade would
    push the account over the PDT threshold."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        max_day_trades_per_window: int = 3,    # 4th is the violation
        window_calendar_days: int = 7,
        logger: logging.Logger | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._max_day_trades_per_window = max_day_trades_per_window
        self._window_calendar_days = window_calendar_days
        self._log = logger or logging.getLogger(__name__)

    async def count_recent_day_trades(
        self, *, now_utc: datetime | None = None
    ) -> int:
        """Number of day-trades in the rolling window. A day-trade is a
        Trade with status=CLOSED whose filled_at and closed_at fall on
        the same US/Eastern business day."""
        now_utc = now_utc or datetime.now(tz=timezone.utc)
        window_start = now_utc - timedelta(days=self._window_calendar_days)

        async with self._session_factory() as session:
            stmt = (
                select(Trade.filled_at, Trade.closed_at)
                .where(
                    Trade.status == TradeStatus.CLOSED,
                    Trade.closed_at >= window_start,
                    Trade.filled_at.is_not(None),
                    Trade.closed_at.is_not(None),
                )
            )
            result = await session.execute(stmt)
            rows = result.all()

        # Day-bucketing happens in Python so we get correct US/Eastern
        # date semantics without dialect-specific SQL.
        count = 0
        for filled_at, closed_at in rows:
            if (
                filled_at.astimezone(_US_EASTERN).date()
                == closed_at.astimezone(_US_EASTERN).date()
            ):
                count += 1
        return count

    async def would_violate_pdt(
        self, *, now_utc: datetime | None = None
    ) -> bool:
        """Returns True if a NEW day-trade right now would put the account
        at or over the PDT limit. Fail-closed: callers reject the
        candidate (`DROP_PDT_RULE`)."""
        recent = await self.count_recent_day_trades(now_utc=now_utc)
        violates = recent >= self._max_day_trades_per_window
        if violates:
            self._log.warning(
                "pdt_threshold_reached recent_day_trades=%d max=%d",
                recent, self._max_day_trades_per_window,
            )
        return violates
