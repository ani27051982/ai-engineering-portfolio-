# The store interface the service depends on, the ledger invariant check shared by both
# stores, and the idempotency decision logic shared by both stores.
#
# Author: Animesh Kumar Dubey

"""``Store`` and ``UnitOfWork`` protocols.

A unit of work is one atomic transaction: every write made through it commits together or
not at all. The in-memory store serializes units of work with one lock and an undo log;
the Postgres store maps a unit of work onto one database transaction with row locks.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Protocol

from ..domain import AccountType, Direction, PaymentState
from ..errors import ProblemError, UnbalancedTransaction
from .models import (
    IDEM_COMPLETED,
    Account,
    Balance,
    IdempotencyRecord,
    LedgerTransaction,
    Merchant,
    OutboxRecord,
    Payment,
    PaymentEvent,
    Posting,
    Reconciliation,
    Refund,
)


class AlreadyExists(ProblemError):
    def __init__(self, detail: str) -> None:
        super().__init__(409, "already_exists", detail)


class LostIdempotencyLock(ProblemError):
    """Another request took over this idempotency key while we were still working: our
    transaction must not commit, or the operation would run twice."""

    def __init__(self) -> None:
        super().__init__(
            409,
            "request_in_progress",
            "the idempotency key was taken over by a newer attempt; retry to get its result",
            retry_after_s=1,
        )
        self.headers["Retry-After"] = "1"


def validate_postings(lines: Sequence[tuple[Account, Direction, int]]) -> None:
    """The double-entry invariant, checked in code before anything is written (the
    database checks it again with a deferred constraint trigger)."""
    if len(lines) < 2:
        raise UnbalancedTransaction("a ledger transaction needs at least two postings")
    totals: dict[str, list[int]] = {}
    for account, direction, amount in lines:
        if not isinstance(amount, int) or isinstance(amount, bool) or amount <= 0:
            raise UnbalancedTransaction(f"posting amount must be a positive integer, got {amount!r}")
        side = totals.setdefault(account.currency, [0, 0])
        side[0 if direction == Direction.DEBIT else 1] += amount
    for currency, (debits, credits) in sorted(totals.items()):
        if debits != credits:
            raise UnbalancedTransaction(f"{currency}: debits {debits} != credits {credits}")


def signed_balance(account_type: AccountType, debits: int, credits: int) -> int:
    """Balance on the account's normal side (positive when it holds what it should)."""
    return debits - credits if account_type.normal_side == Direction.DEBIT else credits - debits


@dataclass(frozen=True)
class IdemRequest:
    scope: str
    key: str
    method: str
    path: str
    request_hash: str


@dataclass(frozen=True)
class IdemBegin:
    """Outcome of claiming an idempotency key: proceed, replay, mismatch or in_progress."""

    outcome: str
    lock_token: str | None = None
    expires_at: datetime | None = None  # of the row that was claimed (proceed)
    record: IdempotencyRecord | None = None
    retry_after_s: int = 1
    takeover: bool = False


def decide_existing(row: IdempotencyRecord, req: IdemRequest, now: datetime, lock_timeout_s: float) -> tuple[str, int]:
    """What to do with a key that already has a live row: (outcome, retry_after_s).

    Same key, different method, path or body -> mismatch (422). Completed -> replay.
    In progress and fresh -> in_progress (409). In progress but not renewed for the lock
    timeout -> takeover: a running request renews its lock, so the first attempt most
    likely crashed, and its transaction rolled back, so running it again is safe."""
    if (row.method, row.path, row.request_hash) != (req.method, req.path, req.request_hash):
        return "mismatch", 0
    if row.status == IDEM_COMPLETED:
        return "replay", 0
    age = (now - row.locked_at).total_seconds()
    if age >= lock_timeout_s:
        return "takeover", 0
    # Retry-After stays short: a live request normally finishes well within a second.
    return "in_progress", 1


def expires(now: datetime, ttl_s: int) -> datetime:
    return now + timedelta(seconds=ttl_s)


class UnitOfWork(Protocol):
    # accounts and balances
    def insert_account(self, account: Account) -> None: ...
    def get_account(self, account_id: str) -> Account | None: ...
    def find_account(self, code: str, currency: str) -> Account | None: ...
    def list_accounts(self) -> list[Account]: ...
    def get_balance(self, account_id: str) -> Balance: ...
    def all_balances(self) -> dict[str, Balance]: ...
    def list_postings(self, account_id: str, limit: int) -> list[tuple[Posting, LedgerTransaction]]: ...
    def lock_balances(self, account_ids: Sequence[str]) -> None: ...
    def post(
        self, tx: LedgerTransaction, lines: Sequence[tuple[Account, Direction, int]], defer_balances: bool = False
    ) -> LedgerTransaction: ...
    def flush_balances(self) -> None: ...
    def get_transaction(self, tx_id: str) -> LedgerTransaction | None: ...
    def count_transactions(self) -> int: ...
    def verify_balances(self) -> list[dict[str, Any]]: ...

    # merchants and payments
    def insert_merchant(self, merchant: Merchant) -> None: ...
    def get_merchant(self, merchant_id: str) -> Merchant | None: ...
    def list_merchants(self) -> list[Merchant]: ...
    def insert_payment(self, payment: Payment) -> None: ...
    def update_payment(self, payment: Payment) -> None: ...
    def get_payment(self, payment_id: str, lock: bool = False) -> Payment | None: ...
    def lock_payments(self, payment_ids: Sequence[str]) -> list[Payment]: ...
    def payment_refs(self, ids: Sequence[str], refs: Sequence[str]) -> list[tuple[str, str | None]]: ...
    def list_payments(self, state: PaymentState | None, merchant_id: str | None, limit: int) -> list[Payment]: ...
    def captured_unsettled(self) -> list[Payment]: ...
    def add_payment_event(self, event: PaymentEvent) -> None: ...
    def payment_events(self, payment_id: str) -> list[PaymentEvent]: ...
    def add_refund(self, refund: Refund) -> None: ...
    def payment_refunds(self, payment_id: str) -> list[Refund]: ...
    def payment_transaction_ids(self, payment_id: str) -> list[str]: ...

    # outbox, idempotency, reconciliation, statements
    def add_outbox(self, record: OutboxRecord) -> None: ...
    def complete_idempotency(
        self, scope: str, key: str, lock_token: str, status: int, body: str, content_type: str, now: datetime
    ) -> None: ...
    def reconciliation_lock(self) -> None: ...
    def reconciliation_by_hash(self, sha256: str) -> Reconciliation | None: ...
    def get_reconciliation(self, rec_id: str) -> Reconciliation | None: ...
    def list_reconciliations(self, limit: int) -> list[Reconciliation]: ...
    def insert_reconciliation(self, rec: Reconciliation) -> None: ...
    def statements(self, merchant_id: str) -> list[dict[str, Any]]: ...


class Store(Protocol):
    kind: str

    def uow(self) -> AbstractContextManager[UnitOfWork]: ...
    def idem_begin(self, req: IdemRequest, now: datetime, lock_timeout_s: float, ttl_s: int) -> IdemBegin: ...
    def idem_complete(
        self, scope: str, key: str, lock_token: str, status: int, body: str, content_type: str, now: datetime
    ) -> None: ...
    def idem_release(self, scope: str, key: str, lock_token: str) -> None: ...
    def idem_renew(self, held: Sequence[tuple[str, str, str]], now: datetime) -> None: ...
    def relay_outbox(
        self, limit: int, publish: Callable[[OutboxRecord], None], now: Callable[[], datetime]
    ) -> tuple[int, int]: ...
    def outbox_pending(self) -> int: ...
    def apply_statement_event(self, group: str, event_id: str, payload: dict[str, Any]) -> bool: ...
    def ping(self) -> None: ...
    def close(self) -> None: ...


def iter_chunks(items: Sequence[Any], size: int) -> Iterator[Sequence[Any]]:
    for i in range(0, len(items), size):
        yield items[i : i + size]
