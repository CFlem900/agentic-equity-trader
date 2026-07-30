"""
Shared risk-based position sizing helper.

Extracted from BaselineMomentumStrategy so multiple entry strategies
(baseline, predictive ML, future variants) compute size identically
from the same inputs. A divergence between strategies in HOW shares
are derived from bankroll + stop distance would silently bias which
strategy out-trades the others — keeping the math in one place
removes that footgun.

Inputs are all keyword-only so call sites can't accidentally swap
positional args. Output is `(shares, sizing_inputs)`:

  - `shares` is an integer Decimal (floor-rounded). `Decimal('0')`
    means "no valid size — caller should skip this candidate".
  - `sizing_inputs` is a forensic record of every input to the
    decision, destined for trades.decision_inputs JSON. Includes
    both candidate share counts (risk vs notional) and which cap
    won — answers "why this size?" without re-deriving from logs.

See config.BANKROLL_RISK_PER_TRADE_PCT and config.MAX_NOTIONAL_PER_TRADE_USD
for the formula and forensic justification.
"""
from __future__ import annotations

from decimal import ROUND_DOWN, Decimal
from typing import Any


def calculate_quantity(
    *,
    ask_usd: Decimal,
    buying_power_usd: Decimal,
    risk_per_trade_pct: Decimal,
    max_notional_per_trade_usd: Decimal,
    stop_loss_bps: int | None,
) -> tuple[Decimal, dict[str, Any]]:
    """Risk-based sizing with hard notional cap.

    Formula:
      risk_dollars    = buying_power_usd × risk_per_trade_pct
      stop_distance   = ask_usd × (stop_loss_bps / 10_000)
      shares_risk     = risk_dollars / stop_distance
      shares_notional = max_notional_per_trade_usd / ask_usd
      final           = floor( min(shares_risk, shares_notional) )

    If stop_loss_bps is None, the risk denominator is undefined and
    the notional cap alone determines the share count.
    """
    # Notional cap is always computable from ask alone. It's the
    # second guard: even when the risk formula calls for an absurd
    # quantity (pathologically tight stop), we never exceed it.
    max_shares_from_notional = max_notional_per_trade_usd / ask_usd

    inputs: dict[str, Any] = {
        "sizing_buying_power_usd": str(buying_power_usd),
        "sizing_ask_usd": str(ask_usd),
        "sizing_risk_per_trade_pct": float(risk_per_trade_pct),
        "sizing_max_notional_per_trade_usd": str(max_notional_per_trade_usd),
        "sizing_stop_loss_bps": stop_loss_bps,
        "sizing_max_shares_from_notional": str(max_shares_from_notional),
    }

    if stop_loss_bps is None:
        # No stop → no risk denominator. Fall back to the notional
        # cap alone. Operator may legitimately want stop disabled
        # (e.g., during a controlled experiment); the notional cap
        # still bounds blast radius. Branch is recorded so a
        # post-mortem can distinguish "no stop configured" from
        # "risk-sized below cap".
        final_shares = max_shares_from_notional
        inputs["sizing_max_shares_from_risk"] = None
        inputs["sizing_cap_applied"] = "notional_only_no_stop"
    else:
        risk_dollars = buying_power_usd * risk_per_trade_pct
        # stop_distance per share, in USD: ask × (bps / 10_000).
        stop_distance = (
            ask_usd * Decimal(stop_loss_bps) / Decimal(10000)
        )
        if stop_distance <= 0:
            # Defensive: positive ask × positive bps cannot be zero
            # in pure arithmetic, but Decimal quantization edge cases
            # could conceivably produce it. Fail-closed (skip) rather
            # than risk a div-by-zero.
            inputs["sizing_max_shares_from_risk"] = None
            inputs["sizing_cap_applied"] = "skipped_stop_distance_zero"
            return Decimal("0"), inputs

        max_shares_from_risk = risk_dollars / stop_distance
        final_shares = min(max_shares_from_risk, max_shares_from_notional)
        inputs["sizing_risk_dollars"] = str(risk_dollars)
        inputs["sizing_stop_distance_usd"] = str(stop_distance)
        inputs["sizing_max_shares_from_risk"] = str(max_shares_from_risk)
        if max_shares_from_risk < max_shares_from_notional:
            inputs["sizing_cap_applied"] = "risk"
        elif max_shares_from_notional < max_shares_from_risk:
            inputs["sizing_cap_applied"] = "notional"
        else:
            inputs["sizing_cap_applied"] = "tie"

    # Phase 1: integer shares. ROUND_DOWN guarantees we never breach
    # either cap due to rounding-up. Fractional-share support is a
    # separate broker-capability story.
    shares = final_shares.quantize(Decimal("1"), rounding=ROUND_DOWN)
    inputs["sizing_final_shares"] = str(shares)
    return shares, inputs
