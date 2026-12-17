# Money in integer minor units: supported currencies and the merchant fee, rounded half to
# even with integer arithmetic only (no floats, no Decimal).
#
# Author: Animesh Kumar Dubey

"""Amounts are Python ints holding minor units (cents, paise, pence) with an ISO 4217 code.

The fee on a capture is ``round_half_even(amount * fee_bps / 10000) + fee_fixed``, capped
at the captured amount so the merchant's share is never negative.
"""

from __future__ import annotations

CURRENCIES: tuple[str, ...] = ("USD", "EUR", "INR", "GBP")
MAX_AMOUNT = 10**12  # one trillion minor units; fits Postgres bigint and Java long comfortably
BPS_DENOMINATOR = 10_000


def is_supported(currency: str) -> bool:
    return currency in CURRENCIES


def round_half_even_div(numerator: int, denominator: int) -> int:
    """numerator / denominator rounded half to even, for non-negative integers."""
    if numerator < 0 or denominator <= 0:
        raise ValueError("round_half_even_div expects numerator >= 0 and denominator > 0")
    quotient, remainder = divmod(numerator, denominator)
    twice = remainder * 2
    if twice > denominator or (twice == denominator and quotient % 2 == 1):
        quotient += 1
    return quotient


def capture_fee(amount: int, fee_bps: int, fee_fixed: int) -> int:
    """Fee kept by the platform on a capture of ``amount`` minor units."""
    if amount <= 0:
        raise ValueError("amount must be positive")
    variable = round_half_even_div(amount * fee_bps, BPS_DENOMINATOR)
    return min(amount, variable + fee_fixed)


def format_minor(amount: int, currency: str) -> str:
    """Human readable amount for logs and the demo (all supported currencies use 2 decimals)."""
    sign = "-" if amount < 0 else ""
    whole, cents = divmod(abs(amount), 100)
    return f"{sign}{whole:,}.{cents:02d} {currency}"
