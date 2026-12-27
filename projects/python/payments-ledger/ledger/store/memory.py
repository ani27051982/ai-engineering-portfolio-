# In-memory store used offline (no DATABASE_URL): the same unit-of-work semantics as the
# Postgres store, serialized by one lock, with an undo log for rollback.
#
# Author: Animesh Kumar Dubey

"""MemoryStore keeps everything in dicts. A unit of work holds a re-entrant lock for its
whole duration, so units of work are serializable, and records an undo action for every
write; an exception inside the unit of work runs the undo log in reverse, which gives the
same all-or-nothing behaviour as a database transaction rollback.

Objects handed out are copies, so a caller that mutates a payment and then fails does not
leave a half-updated record behind."""

from __future__ import annotations

import copy
import hashlib
import logging
import threading
import uuid
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

from ..domain import SYSTEM_ACCOUNTS, Direction, PaymentState
from ..money import CURRENCIES
from .base import (
    AlreadyExists,
    IdemBegin,
    IdemRequest,
    LostIdempotencyLock,
    decide_existing,
    expires,
    validate_postings,
)
from .models import (
    IDEM_COMPLETED,
    IDEM_IN_PROGRESS,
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
from .projection import STATEMENT_FIELDS, net_payable, statement_delta

logger = logging.getLogger(__name__)

EPOCH = datetime(2026, 1, 1, tzinfo=UTC)


def system_account_id(code: str, currency: str) -> str:
    """Deterministic id of a system account: md5 of "code:currency" read as a UUID. The SQL
    migration computes the same value with md5(...)::uuid, so both stores agree."""
    return str(uuid.UUID(hashlib.md5(f"{code}:{currency}".encode()).hexdigest()))


class MemoryStore:
    kind = "memory"

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.accounts: dict[str, Account] = {}
        self.account_index: dict[tuple[str, str], str] = {}
        self.balances: dict[str, Balance] = {}
        self.transactions: dict[str, LedgerTransaction] = {}
        self.postings_by_account: dict[str, list[Posting]] = {}
        self.posting_seq = 0
        self.merchants: dict[str, Merchant] = {}
        self.payments: dict[str, Payment] = {}
        self.processor_refs: dict[str, str] = {}
        self.events: dict[str, list[PaymentEvent]] = {}
        self.refunds: dict[str, list[Refund]] = {}
        self.payment_txs: dict[str, list[str]] = {}
        self.outbox: list[OutboxRecord] = []
        self.outbox_seq = 0
        self.idem: dict[tuple[str, str], IdempotencyRecord] = {}
        self.recons: dict[str, Reconciliation] = {}
        self.recon_by_hash: dict[str, str] = {}
        self.statement_rows: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.processed_events: set[tuple[str, str]] = set()
        for currency in CURRENCIES:
            for code, account_type in SYSTEM_ACCOUNTS:
                account = Account(system_account_id(code, currency), code, account_type, currency, True, EPOCH)
                self.accounts[account.id] = account
                self.account_index[(code, currency)] = account.id
                self.balances[account.id] = Balance(account.id, updated_at=EPOCH)
                self.postings_by_account[account.id] = []

    # ---- units of work ------------------------------------------------------------------
    @contextmanager
    def uow(self) -> Iterator[_MemoryUow]:
        with self._lock:
            work = _MemoryUow(self)
            try:
                yield work
            except BaseException:
                work.rollback()
                raise

    # ---- idempotency (each call is its own atomic step) ---------------------------------
    def idem_begin(self, req: IdemRequest, now: datetime, lock_timeout_s: float, ttl_s: int) -> IdemBegin:
        with self._lock:
            row = self.idem.get((req.scope, req.key))
            if row is not None and row.expires_at <= now:
                del self.idem[(req.scope, req.key)]
                row = None
            if row is None:
                token = uuid.uuid4().hex
                self.idem[(req.scope, req.key)] = row = IdempotencyRecord(
                    req.scope,
                    req.key,
                    req.method,
                    req.path,
                    req.request_hash,
                    IDEM_IN_PROGRESS,
                    token,
                    now,
                    now,
                    expires(now, ttl_s),
                )
                return IdemBegin("proceed", lock_token=token, expires_at=row.expires_at)
            outcome, retry_after = decide_existing(row, req, now, lock_timeout_s)
            if outcome == "takeover":
                row.lock_token = uuid.uuid4().hex
                row.locked_at = now
                return IdemBegin("proceed", lock_token=row.lock_token, expires_at=row.expires_at, takeover=True)
            return IdemBegin(outcome, record=copy.copy(row), retry_after_s=retry_after)

    def idem_complete(
        self, scope: str, key: str, lock_token: str, status: int, body: str, content_type: str, now: datetime
    ) -> None:
        with self.uow() as work:
            work.complete_idempotency(scope, key, lock_token, status, body, content_type, now)

    def idem_release(self, scope: str, key: str, lock_token: str) -> None:
        with self._lock:
            row = self.idem.get((scope, key))
            if row is not None and row.status == IDEM_IN_PROGRESS and row.lock_token == lock_token:
                del self.idem[(scope, key)]

    def idem_renew(self, held: Sequence[tuple[str, str, str]], now: datetime) -> None:
        with self._lock:
            for scope, key, lock_token in held:
                row = self.idem.get((scope, key))
                if row is not None and row.status == IDEM_IN_PROGRESS and row.lock_token == lock_token:
                    row.locked_at = now

    # ---- outbox relay -------------------------------------------------------------------
    def relay_outbox(
        self, limit: int, publish: Callable[[OutboxRecord], None], now: Callable[[], datetime]
    ) -> tuple[int, int]:
        """Publish pending rows in id order; stop at the first failure so order is kept.
        The lock is not held while publishing, so a slow broker does not stall requests
        (there is only one relay per process in memory mode)."""
        with self._lock:
            pending = [r for r in self.outbox if r.published_at is None][:limit]
        published = failed = 0
        for record in pending:
            try:
                publish(record)
            except Exception as exc:  # noqa: BLE001 - recorded on the row, retried next pass
                with self._lock:
                    record.attempts += 1
                    record.last_error = f"{type(exc).__name__}: {exc}"[:500]
                failed += 1
                break
            with self._lock:
                record.published_at = now()
                record.attempts += 1
            published += 1
        return published, failed

    def outbox_pending(self) -> int:
        with self._lock:
            return sum(1 for r in self.outbox if r.published_at is None)

    # ---- statement projection -----------------------------------------------------------
    def apply_statement_event(self, group: str, event_id: str, payload: dict[str, Any]) -> bool:
        with self._lock:
            if (group, event_id) in self.processed_events:
                return False
            merchant_id, currency, day, delta = statement_delta(payload)
            row = self.statement_rows.setdefault(
                (merchant_id, currency, day.isoformat()),
                {
                    "merchant_id": merchant_id,
                    "currency": currency,
                    "day": day.isoformat(),
                    **dict.fromkeys(STATEMENT_FIELDS, 0),
                },
            )
            for name, value in delta.items():
                row[name] += value
            self.processed_events.add((group, event_id))
            return True

    def ping(self) -> None:
        return None

    def close(self) -> None:
        return None


class _MemoryUow:
    def __init__(self, store: MemoryStore) -> None:
        self.s = store
        self._undo: list[Callable[[], None]] = []

    def rollback(self) -> None:
        for action in reversed(self._undo):
            action()
        self._undo.clear()

    # ---- accounts -----------------------------------------------------------------------
    def insert_account(self, account: Account) -> None:
        s = self.s
        if (account.code, account.currency) in s.account_index:
            raise AlreadyExists(f"account {account.code} ({account.currency}) already exists")
        s.accounts[account.id] = account
        s.account_index[(account.code, account.currency)] = account.id
        s.balances[account.id] = Balance(account.id, updated_at=account.created_at)
        s.postings_by_account[account.id] = []

        def undo() -> None:
            del s.accounts[account.id]
            del s.account_index[(account.code, account.currency)]
            del s.balances[account.id]
            del s.postings_by_account[account.id]

        self._undo.append(undo)

    def get_account(self, account_id: str) -> Account | None:
        return self.s.accounts.get(account_id)

    def find_account(self, code: str, currency: str) -> Account | None:
        account_id = self.s.account_index.get((code, currency))
        return self.s.accounts.get(account_id) if account_id else None

    def list_accounts(self) -> list[Account]:
        return sorted(self.s.accounts.values(), key=lambda a: (a.currency, a.code))

    def get_balance(self, account_id: str) -> Balance:
        return copy.copy(self.s.balances[account_id])

    def all_balances(self) -> dict[str, Balance]:
        return {k: copy.copy(v) for k, v in self.s.balances.items()}

    def list_postings(self, account_id: str, limit: int) -> list[tuple[Posting, LedgerTransaction]]:
        rows = self.s.postings_by_account.get(account_id, [])[-limit:][::-1]
        return [(p, self.s.transactions[p.transaction_id]) for p in rows]

    def lock_balances(self, account_ids: Sequence[str]) -> None:
        return None  # the unit of work already holds the store lock

    def flush_balances(self) -> None:
        return None  # post() has updated the balances already

    def post(
        self, tx: LedgerTransaction, lines: Sequence[tuple[Account, Direction, int]], defer_balances: bool = False
    ) -> LedgerTransaction:
        validate_postings(lines)
        s = self.s
        old_seq = s.posting_seq
        old_balances = {a.id: copy.copy(s.balances[a.id]) for a, _, _ in lines}
        tx.postings = []
        for account, direction, amount in lines:
            s.posting_seq += 1
            posting = Posting(s.posting_seq, tx.id, account.id, direction, amount, account.currency, tx.created_at)
            tx.postings.append(posting)
            s.postings_by_account[account.id].append(posting)
            bal = s.balances[account.id]
            if direction == Direction.DEBIT:
                bal.debits += amount
            else:
                bal.credits += amount
            bal.version += 1
            bal.updated_at = tx.created_at
        s.transactions[tx.id] = tx
        if tx.payment_id:
            s.payment_txs.setdefault(tx.payment_id, []).append(tx.id)

        def undo() -> None:
            for posting in tx.postings:
                s.postings_by_account[posting.account_id].remove(posting)
            s.balances.update(old_balances)
            s.posting_seq = old_seq
            del s.transactions[tx.id]
            if tx.payment_id:
                s.payment_txs[tx.payment_id].remove(tx.id)

        self._undo.append(undo)
        return tx

    def get_transaction(self, tx_id: str) -> LedgerTransaction | None:
        return self.s.transactions.get(tx_id)

    def count_transactions(self) -> int:
        return len(self.s.transactions)

    def verify_balances(self) -> list[dict[str, Any]]:
        problems = []
        for account_id, bal in self.s.balances.items():
            debits = sum(p.amount for p in self.s.postings_by_account[account_id] if p.direction == Direction.DEBIT)
            credits = sum(p.amount for p in self.s.postings_by_account[account_id] if p.direction == Direction.CREDIT)
            if (debits, credits) != (bal.debits, bal.credits):
                problems.append(
                    {"account_id": account_id, "cached": [bal.debits, bal.credits], "postings": [debits, credits]}
                )
        return problems

    # ---- merchants and payments ---------------------------------------------------------
    def insert_merchant(self, merchant: Merchant) -> None:
        if merchant.id in self.s.merchants:
            raise AlreadyExists(f"merchant {merchant.id} already exists")
        self.s.merchants[merchant.id] = merchant
        self._undo.append(lambda: self.s.merchants.pop(merchant.id))

    def get_merchant(self, merchant_id: str) -> Merchant | None:
        return self.s.merchants.get(merchant_id)

    def list_merchants(self) -> list[Merchant]:
        return sorted(self.s.merchants.values(), key=lambda m: m.id)

    def insert_payment(self, payment: Payment) -> None:
        self.s.payments[payment.id] = replace(payment)
        self.s.events.setdefault(payment.id, [])
        self.s.refunds.setdefault(payment.id, [])
        self._undo.append(lambda: self.s.payments.pop(payment.id))
        self._index_processor_ref(payment)

    def _index_processor_ref(self, payment: Payment) -> None:
        if payment.processor_ref and payment.processor_ref not in self.s.processor_refs:
            self.s.processor_refs[payment.processor_ref] = payment.id
            self._undo.append(lambda: self.s.processor_refs.pop(payment.processor_ref))

    def update_payment(self, payment: Payment) -> None:
        previous = self.s.payments[payment.id]
        payment.version = previous.version + 1
        self.s.payments[payment.id] = replace(payment)
        self._undo.append(lambda: self.s.payments.__setitem__(payment.id, previous))
        self._index_processor_ref(payment)

    def get_payment(self, payment_id: str, lock: bool = False) -> Payment | None:
        payment = self.s.payments.get(payment_id)
        return replace(payment) if payment else None

    def lock_payments(self, payment_ids: Sequence[str]) -> list[Payment]:
        return [replace(self.s.payments[pid]) for pid in sorted(set(payment_ids)) if pid in self.s.payments]

    def payment_refs(self, ids: Sequence[str], refs: Sequence[str]) -> list[tuple[str, str | None]]:
        found = {pid for pid in ids if pid in self.s.payments}
        found |= {self.s.processor_refs[ref] for ref in refs if ref in self.s.processor_refs}
        return [(pid, self.s.payments[pid].processor_ref) for pid in found]

    def list_payments(self, state: PaymentState | None, merchant_id: str | None, limit: int) -> list[Payment]:
        rows = [
            p
            for p in self.s.payments.values()
            if (state is None or p.state == state) and (merchant_id is None or p.merchant_id == merchant_id)
        ]
        rows.sort(key=lambda p: (p.created_at, p.id), reverse=True)
        return [replace(p) for p in rows[:limit]]

    def captured_unsettled(self) -> list[Payment]:
        # Captured and not yet settled, including payments refunded before settlement.
        settleable = (PaymentState.CAPTURED, PaymentState.PARTIALLY_REFUNDED, PaymentState.REFUNDED)
        rows = [
            replace(p)
            for p in self.s.payments.values()
            if p.state in settleable and p.captured_amount > 0 and p.settled_at is None
        ]
        return sorted(rows, key=lambda p: (p.created_at, p.id))

    def add_payment_event(self, event: PaymentEvent) -> None:
        events = self.s.events.setdefault(event.payment_id, [])
        events.append(event)
        self._undo.append(lambda: events.remove(event))

    def payment_events(self, payment_id: str) -> list[PaymentEvent]:
        return list(self.s.events.get(payment_id, []))

    def add_refund(self, refund: Refund) -> None:
        refunds = self.s.refunds.setdefault(refund.payment_id, [])
        refunds.append(refund)
        self._undo.append(lambda: refunds.remove(refund))

    def payment_refunds(self, payment_id: str) -> list[Refund]:
        return list(self.s.refunds.get(payment_id, []))

    def payment_transaction_ids(self, payment_id: str) -> list[str]:
        return list(self.s.payment_txs.get(payment_id, []))

    # ---- outbox, idempotency, reconciliation, statements --------------------------------
    def add_outbox(self, record: OutboxRecord) -> None:
        self.s.outbox_seq += 1
        record.id = self.s.outbox_seq
        self.s.outbox.append(record)

        def undo() -> None:
            self.s.outbox.remove(record)
            self.s.outbox_seq -= 1

        self._undo.append(undo)

    def complete_idempotency(
        self, scope: str, key: str, lock_token: str, status: int, body: str, content_type: str, now: datetime
    ) -> None:
        row = self.s.idem.get((scope, key))
        if row is None or row.status != IDEM_IN_PROGRESS or row.lock_token != lock_token:
            raise LostIdempotencyLock()
        previous = copy.copy(row)
        row.status = IDEM_COMPLETED
        row.response_status = status
        row.response_body = body
        row.content_type = content_type
        self._undo.append(lambda: self.s.idem.__setitem__((scope, key), previous))

    def reconciliation_lock(self) -> None:
        return None  # the unit of work already holds the store lock

    def reconciliation_by_hash(self, sha256: str) -> Reconciliation | None:
        rec_id = self.s.recon_by_hash.get(sha256)
        return self.s.recons.get(rec_id) if rec_id else None

    def get_reconciliation(self, rec_id: str) -> Reconciliation | None:
        return self.s.recons.get(rec_id)

    def list_reconciliations(self, limit: int) -> list[Reconciliation]:
        rows = sorted(self.s.recons.values(), key=lambda r: (r.created_at, r.id), reverse=True)
        return rows[:limit]

    def insert_reconciliation(self, rec: Reconciliation) -> None:
        if rec.file_sha256 in self.s.recon_by_hash:
            raise AlreadyExists(f"settlement file {rec.file_sha256} was already reconciled")
        self.s.recons[rec.id] = rec
        self.s.recon_by_hash[rec.file_sha256] = rec.id

        def undo() -> None:
            del self.s.recons[rec.id]
            del self.s.recon_by_hash[rec.file_sha256]

        self._undo.append(undo)

    def statements(self, merchant_id: str) -> list[dict[str, Any]]:
        rows = [dict(r) for (m, _, _), r in self.s.statement_rows.items() if m == merchant_id]
        for row in rows:
            row["net_payable"] = net_payable(row)
        return sorted(rows, key=lambda r: (r["day"], r["currency"]))
