# Unit tests for integer money, the fee rule (round half to even) and the payment state
# machine's transition table.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import pytest

from ledger.domain import (
    TRANSITIONS,
    AccountType,
    Action,
    Direction,
    PaymentState,
    allowed_actions,
    next_state,
)
from ledger.money import capture_fee, format_minor, round_half_even_div

S = PaymentState


@pytest.mark.parametrize(
    ("num", "den", "expected"),
    [(5, 10, 0), (15, 10, 2), (25, 10, 2), (35, 10, 4), (14, 10, 1), (16, 10, 2), (0, 7, 0), (10, 10, 1)],
)
def test_round_half_even(num, den, expected):
    assert round_half_even_div(num, den) == expected


def test_round_half_even_rejects_negative():
    with pytest.raises(ValueError):
        round_half_even_div(-1, 10)


@pytest.mark.parametrize(
    ("amount", "bps", "fixed", "fee"),
    [
        (10_000, 290, 30, 320),  # 290.0 + 30
        (1_000, 290, 30, 59),  # 29.0 + 30
        (50, 100, 0, 0),  # 0.5 rounds to the even 0
        (150, 100, 0, 2),  # 1.5 rounds to the even 2
        (250, 100, 0, 2),  # 2.5 rounds to the even 2
        (10, 290, 30, 10),  # capped at the amount: the merchant share is never negative
    ],
)
def test_capture_fee(amount, bps, fixed, fee):
    assert capture_fee(amount, bps, fixed) == fee
    assert isinstance(capture_fee(amount, bps, fixed), int)


def test_capture_fee_rejects_zero():
    with pytest.raises(ValueError):
        capture_fee(0, 290, 30)


def test_format_minor():
    assert format_minor(123456, "USD") == "1,234.56 USD"
    assert format_minor(-5, "EUR") == "-0.05 EUR"


def test_normal_sides():
    assert AccountType.ASSET.normal_side == Direction.DEBIT
    assert AccountType.EXPENSE.normal_side == Direction.DEBIT
    for t in (AccountType.LIABILITY, AccountType.REVENUE, AccountType.EQUITY):
        assert t.normal_side == Direction.CREDIT


LEGAL = {
    (S.CREATED, Action.AUTHORIZE): S.AUTHORIZED,
    (S.AUTHORIZED, Action.CAPTURE): S.CAPTURED,
    (S.CAPTURED, Action.SETTLE): S.SETTLED,
    (S.CREATED, Action.VOID): S.VOIDED,
    (S.AUTHORIZED, Action.VOID): S.VOIDED,
    (S.CREATED, Action.FAIL): S.FAILED,
    (S.AUTHORIZED, Action.FAIL): S.FAILED,
    (S.CAPTURED, Action.REFUND_PARTIAL): S.PARTIALLY_REFUNDED,
    (S.SETTLED, Action.REFUND_PARTIAL): S.PARTIALLY_REFUNDED,
    (S.PARTIALLY_REFUNDED, Action.REFUND_PARTIAL): S.PARTIALLY_REFUNDED,
    (S.CAPTURED, Action.REFUND_FULL): S.REFUNDED,
    (S.SETTLED, Action.REFUND_FULL): S.REFUNDED,
    (S.PARTIALLY_REFUNDED, Action.REFUND_FULL): S.REFUNDED,
}


@pytest.mark.parametrize("state", list(S))
@pytest.mark.parametrize("action", list(Action))
def test_transition_table_is_exactly_the_spec(state, action):
    assert next_state(state, action) == LEGAL.get((state, action))


def test_terminal_states_allow_nothing():
    for state in (S.VOIDED, S.FAILED, S.REFUNDED):
        assert allowed_actions(state) == []


def test_every_action_has_a_row():
    assert set(TRANSITIONS) == set(Action)
