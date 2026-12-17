# Unit tests for the double-entry core: the posting invariant, all-or-nothing units of work
# in the memory store, cached balances and the trial balance.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest

from ledger.domain import AccountType, Direction
from ledger.errors import UnbalancedTransaction
from ledger.store.base import signed_balance, validate_postings
from ledger.store.memory import MemoryStore, system_account_id
from ledger.store.models import Account, LedgerTransaction

NOW = datetime(2026, 12, 14, tzinfo=UTC)


def acct(code: str, currency: str = "USD", type_: AccountType = AccountType.ASSET) -> Account:
    return Account(f"id-{code}-{currency}", code, type_, currency, False, NOW)


def test_balanced_entry_passes():
    validate_postings([(acct("a"), Direction.DEBIT, 100), (acct("b"), Direction.CREDIT, 100)])


@pytest.mark.parametrize(
    "lines",
    [
        [(acct("a"), Direction.DEBIT, 100)],
        [(acct("a"), Direction.DEBIT, 100), (acct("b"), Direction.CREDIT, 99)],
        [(acct("a"), Direction.DEBIT, 0), (acct("b"), Direction.CREDIT, 0)],
        [(acct("a"), Direction.DEBIT, -5), (acct("b"), Direction.CREDIT, -5)],
        [(acct("a"), Direction.DEBIT, 1.5), (acct("b"), Direction.CREDIT, 1.5)],
        # balanced in total but not per currency
        [(acct("a", "USD"), Direction.DEBIT, 100), (acct("b", "EUR"), Direction.CREDIT, 100)],
    ],
)
def test_unbalanced_or_invalid_entries_are_refused(lines):
    with pytest.raises(UnbalancedTransaction):
        validate_postings(lines)


def test_signed_balance_follows_normal_side():
    assert signed_balance(AccountType.ASSET, 100, 30) == 70
    assert signed_balance(AccountType.LIABILITY, 100, 30) == -70


def test_system_account_ids_are_deterministic_and_seeded():
    store = MemoryStore()
    with store.uow() as w:
        account = w.find_account("cash:clearing", "INR")
    assert account is not None and account.system
    assert account.id == system_account_id("cash:clearing", "INR")
    # md5('cash:clearing:INR')::uuid in migration 001 gives the same text (integration test)
    assert str(uuid.UUID(account.id)) == account.id


def test_failed_unit_of_work_rolls_back_everything():
    store = MemoryStore()
    with store.uow() as w:
        cash = w.find_account("cash:clearing", "USD")
        bank = w.find_account("bank:settlement", "USD")
    before = store.balances[cash.id].debits
    with pytest.raises(RuntimeError), store.uow() as w:
        w.post(
            LedgerTransaction("tx-1", "MANUAL", None, None, "", NOW),
            [(cash, Direction.DEBIT, 500), (bank, Direction.CREDIT, 500)],
        )
        raise RuntimeError("boom after posting")
    assert store.balances[cash.id].debits == before
    assert "tx-1" not in store.transactions
    with store.uow() as w:
        assert w.verify_balances() == []
        assert w.count_transactions() == 0


def test_cached_balances_match_postings(api, merchant):
    for amount in (1000, 2500, 777):
        p = api.payment(amount, capture=True)
        api.post(f"/v1/payments/{p['id']}/refunds", {"amount": 100, "reason": "r"})
    assert api.runtime.service.verify_balances() == []


def test_trial_balance_balances_per_currency(api, merchant):
    api.payment(10_000, "USD", capture=True)
    api.payment(5_000, "EUR")
    tb = api.get("/v1/ledger/trial-balance").json()
    assert tb["balanced"] is True
    assert [c["currency"] for c in tb["currencies"]] == ["EUR", "USD"]
    for cur in tb["currencies"]:
        assert cur["total_debits"] == cur["total_credits"]
        assert cur["debit_balances"] == cur["credit_balances"]
    usd = {a["code"]: a for a in tb["currencies"][1]["accounts"]}
    assert usd["cash:clearing"]["debit_balance"] == 10_000
    assert usd["revenue:fees"]["credit_balance"] == 320
    assert usd["merchant:acme-books"]["credit_balance"] == 9_680
    assert usd["auth:holds"]["credit_balance"] == 0  # hold released by the capture
