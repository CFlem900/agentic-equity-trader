"""
BankrollSnapshot — daily account-equity time series.

Forensic motivation
-------------------
Risk-based position sizing (BaselineMomentumStrategy) reads the
bankroll at the start of every cycle. Without a persisted history we
can never reconstruct WHY a given trade got the size it did — the
bankroll number is ephemeral, sourced from a broker API call that
returns a different value each second. The snapshot table captures
the bankroll at known time anchors so post-mortem analytics can:

  - Plot the compounding curve (equity vs time)
  - Diagnose ghost/unsettled-fund leaks (cash vs settled_cash divergence)
  - Reconcile the sizing decision against the bankroll the strategy saw

Append-only
-----------
Rows are INSERT-only; the table is a forensic time series and is never
UPDATEd or DELETEd in normal operation. The bankroll_sweep_loop in
app/main.py writes one row per snapshot interval (default 24 hours)
plus one at process startup.

Conventions enforced in this module
-----------------------------------
* All timestamps UTC + tz-aware (`DateTime(timezone=True)`).
* All amounts USD, `Numeric(18, 4)` Decimal — same precision contract
  as the trades table's price columns.
* All three USD columns NOT NULL: a snapshot with a missing field is
  a forensic half-truth. If the broker can't return a clean balance,
  bankroll_sweep_loop logs at WARNING and skips the write — the next
  scheduled snapshot tries again.
"""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal

from sqlalchemy import BigInteger, DateTime, func
from sqlalchemy.orm import Mapped, mapped_column

# Share the same DeclarativeBase as the trades table so a single
# metadata namespace produces a single schema. Same rationale and
# precision contract as trades.USD_PRECISION (Numeric(18, 4)).
from app.models.trades import Base, USD_PRECISION


class BankrollSnapshot(Base):
    """One row per scheduled bankroll snapshot.

    Columns
    -------
      id                        Monotonic primary key; ordering is by
                                snapshot_time, but id is the canonical
                                row identifier for joins / reconciliation.
      snapshot_time             UTC. When bankroll_sweep_loop took the
                                snapshot. Indexed — most queries are
                                time-bounded ('latest', 'since X').
      total_equity_usd          Account NAV at snapshot time. Mirrors
                                Balance.account_value_usd verbatim.
      settled_cash_usd          Cash that has cleared settlement and is
                                tradeable under cash-account rules.
                                Mirrors Balance.cash_buying_power_usd
                                (NOT Balance.cash_usd — the latter
                                includes unsettled funds, which is
                                exactly the ghost-fund leak this table
                                is designed to detect).
      open_positions_value_usd  Sum of market_value_usd across the open
                                positions returned by broker.get_positions
                                at snapshot time. Stored explicitly (not
                                derived) so reconciliation never has to
                                assume NAV = cash + positions.
    """

    __tablename__ = "bankroll_snapshots"

    id: Mapped[int] = mapped_column(
        BigInteger, primary_key=True, autoincrement=True,
    )
    snapshot_time: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
        index=True,
    )
    total_equity_usd: Mapped[Decimal] = mapped_column(
        USD_PRECISION, nullable=False,
    )
    settled_cash_usd: Mapped[Decimal] = mapped_column(
        USD_PRECISION, nullable=False,
    )
    open_positions_value_usd: Mapped[Decimal] = mapped_column(
        USD_PRECISION, nullable=False,
    )

    def __repr__(self) -> str:
        return (
            f"<BankrollSnapshot id={self.id} t={self.snapshot_time.isoformat()} "
            f"equity={self.total_equity_usd} cash={self.settled_cash_usd} "
            f"positions={self.open_positions_value_usd}>"
        )
