"""
Delta calculation for each event type.

Rules:
  CREDIT  → balance += amount   | no position change
  DEBIT   → balance -= amount   | no position change
  BUY     → balance -= amount   | net_position += amount
  SELL    → balance += amount   | net_position -= amount

Money is always integer paise — never floating point.
"""
from dataclasses import dataclass


@dataclass(frozen=True)
class Delta:
    """Immutable delta to apply to aggregates for a single event."""

    balance_delta: int     # change to account_balances.balance_paise
    position_delta: int    # change to account_positions.net_position (0 if not BUY/SELL)


# Map of event type → (balance_sign, position_sign)
_TYPE_RULES: dict[str, tuple[int, int]] = {
    "CREDIT": (+1, 0),
    "DEBIT":  (-1, 0),
    "BUY":    (-1, +1),
    "SELL":   (+1, -1),
}


def compute_delta(event_type: str, amount_paise: int) -> Delta:
    """
    Given an event type and amount (integer paise), return the Delta
    that should be applied to all aggregate tables.

    Raises ValueError for unknown event types.
    Amount must be a non-negative integer.
    """
    if not isinstance(amount_paise, int):
        raise TypeError(f"amount_paise must be int, got {type(amount_paise).__name__}")
    if amount_paise < 0:
        raise ValueError(f"amount_paise must be non-negative, got {amount_paise}")

    rules = _TYPE_RULES.get(event_type.upper())
    if rules is None:
        raise ValueError(
            f"Unknown event type '{event_type}'. Expected one of: {list(_TYPE_RULES)}"
        )

    balance_sign, position_sign = rules
    return Delta(
        balance_delta=balance_sign * amount_paise,
        position_delta=position_sign * amount_paise,
    )
