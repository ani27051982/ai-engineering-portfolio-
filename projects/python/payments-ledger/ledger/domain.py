# Domain vocabulary: account types and their normal side, posting directions, ledger
# transaction types and the payment state machine as an explicit transition table.
#
# Author: Animesh Kumar Dubey

"""The payment state machine is data, not scattered if statements: ``TRANSITIONS`` maps an
action to the states it may start from and the state it leads to. Anything not in the table
is an illegal transition (HTTP 409)."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class AccountType(StrEnum):
    ASSET = "ASSET"
    LIABILITY = "LIABILITY"
    REVENUE = "REVENUE"
    EXPENSE = "EXPENSE"
    EQUITY = "EQUITY"

    @property
    def normal_side(self) -> Direction:
        # Assets and expenses grow with debits; liabilities, revenue and equity with credits.
        return Direction.DEBIT if self in (AccountType.ASSET, AccountType.EXPENSE) else Direction.CREDIT


class Direction(StrEnum):
    DEBIT = "DEBIT"
    CREDIT = "CREDIT"


class TxType(StrEnum):
    AUTHORIZE = "AUTHORIZE"
    VOID = "VOID"
    CAPTURE = "CAPTURE"
    REFUND = "REFUND"
    SETTLE = "SETTLE"
    FAIL = "FAIL"
    MANUAL = "MANUAL"


class PaymentState(StrEnum):
    CREATED = "CREATED"
    AUTHORIZED = "AUTHORIZED"
    CAPTURED = "CAPTURED"
    SETTLED = "SETTLED"
    VOIDED = "VOIDED"
    FAILED = "FAILED"
    PARTIALLY_REFUNDED = "PARTIALLY_REFUNDED"
    REFUNDED = "REFUNDED"


class Action(StrEnum):
    AUTHORIZE = "authorize"
    CAPTURE = "capture"
    SETTLE = "settle"
    VOID = "void"
    FAIL = "fail"
    REFUND_PARTIAL = "refund_partial"
    REFUND_FULL = "refund_full"


S = PaymentState

# action -> (states it may start from, resulting state)
TRANSITIONS: dict[Action, tuple[frozenset[PaymentState], PaymentState]] = {
    Action.AUTHORIZE: (frozenset({S.CREATED}), S.AUTHORIZED),
    Action.CAPTURE: (frozenset({S.AUTHORIZED}), S.CAPTURED),
    Action.SETTLE: (frozenset({S.CAPTURED}), S.SETTLED),
    Action.VOID: (frozenset({S.CREATED, S.AUTHORIZED}), S.VOIDED),
    Action.FAIL: (frozenset({S.CREATED, S.AUTHORIZED}), S.FAILED),
    Action.REFUND_PARTIAL: (frozenset({S.CAPTURED, S.SETTLED, S.PARTIALLY_REFUNDED}), S.PARTIALLY_REFUNDED),
    Action.REFUND_FULL: (frozenset({S.CAPTURED, S.SETTLED, S.PARTIALLY_REFUNDED}), S.REFUNDED),
}

TERMINAL_STATES = frozenset({S.VOIDED, S.FAILED, S.REFUNDED})


def next_state(current: PaymentState, action: Action) -> PaymentState | None:
    """The state ``action`` leads to from ``current``, or None if the move is illegal."""
    allowed_from, target = TRANSITIONS[action]
    return target if current in allowed_from else None


def allowed_actions(current: PaymentState) -> list[Action]:
    return [a for a, (src, _) in TRANSITIONS.items() if current in src]


@dataclass(frozen=True)
class PostingSpec:
    """One line of a journal entry before it is stored."""

    account_code: str
    direction: Direction
    amount: int


# System accounts created per currency by the first migration (and by the memory store).
SYSTEM_ACCOUNTS: tuple[tuple[str, AccountType], ...] = (
    ("cash:clearing", AccountType.ASSET),
    ("bank:settlement", AccountType.ASSET),
    ("revenue:fees", AccountType.REVENUE),
    ("auth:holds", AccountType.LIABILITY),
    ("auth:receivable", AccountType.ASSET),
)


def merchant_account_code(merchant_id: str) -> str:
    return f"merchant:{merchant_id}"
