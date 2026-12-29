# JSON views of the ledger's records: the exact response shapes of the HTTP API (the Java
# implementation returns the same fields).
#
# Author: Animesh Kumar Dubey

"""Plain functions from records to dicts. Amounts stay integers in minor units and times
are ISO 8601 UTC strings with a Z suffix."""

from __future__ import annotations

from typing import Any

from .domain import AccountType, Action, Direction, allowed_actions
from .jsonutil import ts
from .store.base import signed_balance
from .store.models import (
    Account,
    Balance,
    LedgerTransaction,
    Merchant,
    Payment,
    PaymentEvent,
    Posting,
    Refund,
)


def account_view(a: Account) -> dict[str, Any]:
    return {
        "id": a.id,
        "code": a.code,
        "type": a.type.value,
        "currency": a.currency,
        "normal_side": a.type.normal_side.value,
        "system": a.system,
        "created_at": ts(a.created_at),
    }


def balance_view(a: Account, b: Balance) -> dict[str, Any]:
    return {
        "account_id": a.id,
        "code": a.code,
        "type": a.type.value,
        "currency": a.currency,
        "normal_side": a.type.normal_side.value,
        "debits": b.debits,
        "credits": b.credits,
        "balance": signed_balance(AccountType(a.type), b.debits, b.credits),
        "version": b.version,
        "updated_at": ts(b.updated_at),
    }


def posting_view(p: Posting, tx: LedgerTransaction | None = None, account: Account | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": p.id,
        "transaction_id": p.transaction_id,
        "account_id": p.account_id,
        "direction": p.direction.value,
        "amount": p.amount,
        "currency": p.currency,
        "created_at": ts(p.created_at),
    }
    if account is not None:
        out["account_code"] = account.code
    if tx is not None:
        out["transaction_type"] = tx.type
        out["payment_id"] = tx.payment_id
    return out


def transaction_view(tx: LedgerTransaction, accounts: dict[str, Account]) -> dict[str, Any]:
    totals: dict[str, dict[str, int]] = {}
    for p in tx.postings:
        side = totals.setdefault(p.currency, {"debits": 0, "credits": 0})
        side["debits" if p.direction == Direction.DEBIT else "credits"] += p.amount
    return {
        "id": tx.id,
        "type": tx.type,
        "payment_id": tx.payment_id,
        "reverses_transaction_id": tx.reverses_transaction_id,
        "description": tx.description,
        "created_at": ts(tx.created_at),
        "postings": [posting_view(p, account=accounts.get(p.account_id)) for p in tx.postings],
        "totals": dict(sorted(totals.items())),
    }


def merchant_view(m: Merchant, accounts: list[Account]) -> dict[str, Any]:
    return {
        "id": m.id,
        "name": m.name,
        "fee_bps": m.fee_bps,
        "fee_fixed": m.fee_fixed,
        "created_at": ts(m.created_at),
        "accounts": {a.currency: a.id for a in sorted(accounts, key=lambda a: a.currency)},
    }


def payment_summary(p: Payment) -> dict[str, Any]:
    return {
        "id": p.id,
        "merchant_id": p.merchant_id,
        "amount": p.amount,
        "currency": p.currency,
        "state": p.state.value,
        "customer_ref": p.customer_ref,
        "description": p.description,
        "authorized_amount": p.authorized_amount,
        "captured_amount": p.captured_amount,
        "refunded_amount": p.refunded_amount,
        "fee_amount": p.fee_amount,
        "settled_amount": p.settled_amount,
        "processor_ref": p.processor_ref,
        "failure_reason": p.failure_reason,
        "created_at": ts(p.created_at),
        "updated_at": ts(p.updated_at),
        "settled_at": ts(p.settled_at),
        "version": p.version,
    }


def event_view(e: PaymentEvent, with_names: bool = False) -> dict[str, Any]:
    out: dict[str, Any] = {
        "sequence": e.sequence,
        "event_id": e.id,
        "event_type": e.event_type,
        "from_state": e.from_state.value if e.from_state else None,
        "to_state": e.to_state.value,
        "amount": e.amount,
        "ledger_transaction_id": e.ledger_transaction_id,
        "occurred_at": ts(e.occurred_at),
    }
    if with_names:
        out["by"] = e.actor_name
    return out


def refund_view(r: Refund) -> dict[str, Any]:
    return {
        "id": r.id,
        "amount": r.amount,
        "reason": r.reason,
        "ledger_transaction_id": r.ledger_transaction_id,
        "created_at": ts(r.created_at),
    }


def public_actions(p: Payment) -> list[str]:
    """The API calls a client may make next (authorize, fail and settle are not client calls:
    they happen inside POST /v1/payments and reconciliation)."""
    names = {
        Action.CAPTURE: "capture",
        Action.VOID: "void",
        Action.REFUND_PARTIAL: "refund",
        Action.REFUND_FULL: "refund",
    }
    out: list[str] = []
    for action in allowed_actions(p.state):
        name = names.get(action)
        if name and name not in out and not (name == "refund" and p.refunded_amount >= p.captured_amount):
            out.append(name)
    return out


def payment_detail(
    p: Payment, events: list[PaymentEvent], refunds: list[Refund], tx_ids: list[str], with_names: bool = False
) -> dict[str, Any]:
    """``with_names`` adds who took each step. The answers to changes leave the names out: they
    are stored under the merchant's key, and a merchant's system never reads them."""
    out = payment_summary(p)
    out["allowed_actions"] = public_actions(p)
    out["history"] = [event_view(e, with_names) for e in sorted(events, key=lambda e: e.sequence)]
    out["refunds"] = [refund_view(r) for r in refunds]
    out["ledger_transaction_ids"] = tx_ids
    return out
