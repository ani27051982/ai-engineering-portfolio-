# PostgreSQL store (system of record): one unit of work is one database transaction, with
# row locks taken in a fixed order so concurrent requests cannot deadlock.
#
# Author: Animesh Kumar Dubey

"""PostgresStore.

Locking order inside a transaction, always the same, so there is no wait cycle:

1. the payment row(s), ``SELECT ... FOR UPDATE`` (several at once in payment id order),
2. the cached balance rows of the accounts being posted to, ``SELECT ... FOR UPDATE ORDER BY
   account_id``.

Two requests for the same payment serialize on step 1; postings to shared accounts (cash
clearing, fees) serialize on step 2 only for the few microseconds of the balance update.
The double-entry invariant is checked again at COMMIT by a deferred constraint trigger, and
the journal tables reject UPDATE and DELETE.
"""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from datetime import datetime
from typing import Any

from ..config import Settings
from ..db import make_pool, migrate
from ..domain import AccountType, Direction, PaymentState
from ..errors import ProblemError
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

# pg_advisory_xact_lock keys: "ledg" + 1 (reconciliation) and + 2 (outbox relay)
RECONCILIATION_LOCK = 0x6C656467_01
RELAY_LOCK = 0x6C656467_02

PAYMENT_COLUMNS = (
    "id, merchant_id, amount, currency, state, customer_ref, description, created_at, updated_at, "
    "authorized_amount, captured_amount, refunded_amount, fee_amount, settled_amount, processor_ref, "
    "failure_reason, settled_at, version"
)


def _account(r: dict[str, Any]) -> Account:
    return Account(r["id"], r["code"], AccountType(r["type"]), r["currency"].strip(), r["system"], r["created_at"])


def _payment(r: dict[str, Any]) -> Payment:
    return Payment(
        r["id"],
        r["merchant_id"],
        r["amount"],
        r["currency"].strip(),
        PaymentState(r["state"]),
        r["customer_ref"],
        r["description"],
        r["created_at"],
        r["updated_at"],
        r["authorized_amount"],
        r["captured_amount"],
        r["refunded_amount"],
        r["fee_amount"],
        r["settled_amount"],
        r["processor_ref"],
        r["failure_reason"],
        r["settled_at"],
        r["version"],
    )


def _posting(r: dict[str, Any]) -> Posting:
    return Posting(
        r["id"],
        r["transaction_id"],
        r["account_id"],
        Direction(r["direction"]),
        r["amount"],
        r["currency"].strip(),
        r["created_at"],
    )


def _tx(r: dict[str, Any]) -> LedgerTransaction:
    return LedgerTransaction(
        r["id"], r["type"], r["payment_id"], r["reverses_transaction_id"], r["description"], r["created_at"]
    )


def _idem(r: dict[str, Any]) -> IdempotencyRecord:
    return IdempotencyRecord(
        r["scope"],
        r["key"],
        r["method"],
        r["path"],
        r["request_hash"].strip(),
        r["status"],
        r["lock_token"],
        r["locked_at"],
        r["created_at"],
        r["expires_at"],
        r["response_status"],
        r["response_body"],
        r["content_type"],
    )


class PostgresStore:
    kind = "postgres"

    def __init__(self, pool: Any) -> None:
        self.pool = pool

    @classmethod
    def connect(cls, settings: Settings, run_migrations: bool | None = None) -> PostgresStore:
        assert settings.database_url
        pool = make_pool(
            settings.database_url,
            settings.db_pool_min,
            settings.db_pool_max,
            application_name=f"ledger-py-{settings.replica_id}"[:60],
        )
        if settings.db_migrate_on_start if run_migrations is None else run_migrations:
            applied = migrate(pool)
            if applied:
                logger.info("migrations applied: %s", ", ".join(applied))
        return cls(pool)

    @contextmanager
    def _conn(self) -> Iterator[Any]:
        from psycopg.rows import dict_row

        with self.pool.connection() as conn:
            # The connection goes back to a shared pool: restore the default row factory so
            # code that takes a pooled connection directly (migrations, probes) gets tuples.
            previous = conn.row_factory
            conn.row_factory = dict_row
            try:
                with conn.transaction():
                    yield conn
            finally:
                conn.row_factory = previous

    @contextmanager
    def uow(self) -> Iterator[_PgUow]:
        with self._conn() as conn:
            yield _PgUow(conn)

    # ---- idempotency ----------------------------------------------------------------------
    def idem_begin(self, req: IdemRequest, now: datetime, lock_timeout_s: float, ttl_s: int) -> IdemBegin:
        token = uuid.uuid4().hex
        with self._conn() as conn:
            inserted = conn.execute(
                """INSERT INTO idempotency_keys (scope, key, method, path, request_hash, status, lock_token,
                                                 locked_at, created_at, expires_at)
                   VALUES (%s, %s, %s, %s, %s, 'IN_PROGRESS', %s, %s, %s, %s)
                   ON CONFLICT (scope, key) DO NOTHING RETURNING key""",
                (req.scope, req.key, req.method, req.path, req.request_hash, token, now, now, expires(now, ttl_s)),
            ).fetchone()
            if inserted:
                return IdemBegin("proceed", lock_token=token)
            row = conn.execute(
                "SELECT * FROM idempotency_keys WHERE scope = %s AND key = %s FOR UPDATE", (req.scope, req.key)
            ).fetchone()
            if row is None:  # deleted (released) between the two statements: try again once
                return self.idem_begin(req, now, lock_timeout_s, ttl_s)
            record = _idem(row)
            if record.expires_at <= now:
                # An expired key is free again: start over as a brand new first request.
                conn.execute(
                    """UPDATE idempotency_keys SET method = %s, path = %s, request_hash = %s, status = 'IN_PROGRESS',
                              lock_token = %s, locked_at = %s, created_at = %s, expires_at = %s,
                              response_status = NULL, response_body = NULL, content_type = NULL
                        WHERE scope = %s AND key = %s""",
                    (req.method, req.path, req.request_hash, token, now, now, expires(now, ttl_s), req.scope, req.key),
                )
                return IdemBegin("proceed", lock_token=token)
            outcome, retry_after = decide_existing(record, req, now, lock_timeout_s)
            if outcome == "takeover":
                conn.execute(
                    "UPDATE idempotency_keys SET lock_token = %s, locked_at = %s "
                    "WHERE scope = %s AND key = %s AND lock_token = %s",
                    (token, now, req.scope, req.key, record.lock_token),
                )
                return IdemBegin("proceed", lock_token=token, takeover=True)
            return IdemBegin(outcome, record=record, retry_after_s=retry_after)

    def idem_complete(
        self, scope: str, key: str, lock_token: str, status: int, body: str, content_type: str, now: datetime
    ) -> None:
        with self.uow() as work:
            work.complete_idempotency(scope, key, lock_token, status, body, content_type, now)

    def idem_release(self, scope: str, key: str, lock_token: str) -> None:
        with self._conn() as conn:
            conn.execute(
                "DELETE FROM idempotency_keys WHERE scope = %s AND key = %s AND lock_token = %s "
                "AND status = 'IN_PROGRESS'",
                (scope, key, lock_token),
            )

    # ---- outbox relay -----------------------------------------------------------------------
    def relay_outbox(
        self, limit: int, publish: Callable[[OutboxRecord], None], now: Callable[[], datetime]
    ) -> tuple[int, int]:
        published = failed = 0
        with self._conn() as conn:
            got = conn.execute("SELECT pg_try_advisory_xact_lock(%s) AS ok", (RELAY_LOCK,)).fetchone()
            if not got or not got["ok"]:
                return 0, 0  # another relay replica is publishing; it keeps the order
            rows = conn.execute(
                "SELECT * FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT %s", (limit,)
            ).fetchall()
            for r in rows:
                record = OutboxRecord(
                    r["id"],
                    r["event_id"],
                    r["topic"],
                    r["key"],
                    r["event_type"],
                    r["payload"],
                    r["headers"],
                    r["created_at"],
                    r["published_at"],
                    r["attempts"],
                    r["last_error"],
                )
                try:
                    publish(record)
                except Exception as exc:  # noqa: BLE001 - recorded on the row, retried next pass
                    conn.execute(
                        "UPDATE outbox SET attempts = attempts + 1, last_error = %s WHERE id = %s",
                        (f"{type(exc).__name__}: {exc}"[:500], r["id"]),
                    )
                    failed += 1
                    break
                conn.execute(
                    "UPDATE outbox SET published_at = %s, attempts = attempts + 1, last_error = NULL WHERE id = %s",
                    (now(), r["id"]),
                )
                published += 1
        return published, failed

    def outbox_pending(self) -> int:
        with self._conn() as conn:
            return conn.execute("SELECT count(*) AS n FROM outbox WHERE published_at IS NULL").fetchone()["n"]

    # ---- statement projection -------------------------------------------------------------
    def apply_statement_event(self, group: str, event_id: str, payload: dict[str, Any]) -> bool:
        merchant_id, currency, day, delta = statement_delta(payload)
        with self._conn() as conn:
            fresh = conn.execute(
                "INSERT INTO processed_events (consumer_group, event_id) VALUES (%s, %s) "
                "ON CONFLICT DO NOTHING RETURNING event_id",
                (group, event_id),
            ).fetchone()
            if not fresh:
                return False
            cols = ", ".join(STATEMENT_FIELDS)
            placeholders = ", ".join(["%s"] * len(STATEMENT_FIELDS))
            updates = ", ".join(f"{c} = merchant_statements.{c} + EXCLUDED.{c}" for c in STATEMENT_FIELDS)
            conn.execute(
                f"""INSERT INTO merchant_statements (merchant_id, currency, day, {cols}, updated_at)
                    VALUES (%s, %s, %s, {placeholders}, now())
                    ON CONFLICT (merchant_id, currency, day) DO UPDATE SET {updates}, updated_at = now()""",
                (merchant_id, currency, day, *[delta[c] for c in STATEMENT_FIELDS]),
            )
            return True

    def ping(self) -> None:
        with self._conn() as conn:
            conn.execute("SELECT 1")

    def close(self) -> None:
        self.pool.close()


class _PgUow:
    def __init__(self, conn: Any) -> None:
        self.c = conn

    def _one(self, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
        return self.c.execute(sql, params).fetchone()

    def _all(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        return self.c.execute(sql, params).fetchall()

    # ---- accounts ---------------------------------------------------------------------------
    def insert_account(self, account: Account) -> None:
        row = self._one(
            "INSERT INTO accounts (id, code, type, currency, system, created_at) VALUES (%s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (code, currency) DO NOTHING RETURNING id",
            (account.id, account.code, account.type.value, account.currency, account.system, account.created_at),
        )
        if row is None:
            raise AlreadyExists(f"account {account.code} ({account.currency}) already exists")
        self.c.execute(
            "INSERT INTO account_balances (account_id, updated_at) VALUES (%s, %s)", (account.id, account.created_at)
        )

    def get_account(self, account_id: str) -> Account | None:
        r = self._one("SELECT * FROM accounts WHERE id = %s", (account_id,))
        return _account(r) if r else None

    def find_account(self, code: str, currency: str) -> Account | None:
        r = self._one("SELECT * FROM accounts WHERE code = %s AND currency = %s", (code, currency))
        return _account(r) if r else None

    def list_accounts(self) -> list[Account]:
        return [_account(r) for r in self._all("SELECT * FROM accounts ORDER BY currency, code")]

    def get_balance(self, account_id: str) -> Balance:
        r = self._one("SELECT * FROM account_balances WHERE account_id = %s", (account_id,))
        assert r is not None
        return Balance(r["account_id"], r["debits"], r["credits"], r["version"], r["updated_at"])

    def all_balances(self) -> dict[str, Balance]:
        return {
            r["account_id"]: Balance(r["account_id"], r["debits"], r["credits"], r["version"], r["updated_at"])
            for r in self._all("SELECT * FROM account_balances")
        }

    def list_postings(self, account_id: str, limit: int) -> list[tuple[Posting, LedgerTransaction]]:
        rows = self._all(
            """SELECT p.*, t.type, t.payment_id, t.reverses_transaction_id, t.description, t.created_at AS tx_created
                 FROM postings p JOIN ledger_transactions t ON t.id = p.transaction_id
                WHERE p.account_id = %s ORDER BY p.id DESC LIMIT %s""",
            (account_id, limit),
        )
        return [
            (
                _posting(r),
                LedgerTransaction(
                    r["transaction_id"],
                    r["type"],
                    r["payment_id"],
                    r["reverses_transaction_id"],
                    r["description"],
                    r["tx_created"],
                ),
            )
            for r in rows
        ]

    def post(self, tx: LedgerTransaction, lines: Sequence[tuple[Account, Direction, int]]) -> LedgerTransaction:
        validate_postings(lines)
        self.c.execute(
            "INSERT INTO ledger_transactions (id, type, payment_id, reverses_transaction_id, description, created_at) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (tx.id, tx.type, tx.payment_id, tx.reverses_transaction_id, tx.description, tx.created_at),
        )
        account_ids = sorted({a.id for a, _, _ in lines})
        # Lock the balance rows in account id order: every transaction locks in this order,
        # so two postings to overlapping accounts wait for each other instead of deadlocking.
        locked = self._all(
            "SELECT account_id FROM account_balances WHERE account_id = ANY(%s) ORDER BY account_id FOR UPDATE",
            (account_ids,),
        )
        if len(locked) != len(account_ids):
            raise ProblemError(500, "internal_error", "a posting refers to an account without a balance row")
        tx.postings = []
        deltas: dict[str, list[int]] = {aid: [0, 0] for aid in account_ids}
        for account, direction, amount in lines:
            r = self._one(
                "INSERT INTO postings (transaction_id, account_id, direction, amount, currency, created_at) "
                "VALUES (%s, %s, %s, %s, %s, %s) RETURNING id",
                (tx.id, account.id, direction.value, amount, account.currency, tx.created_at),
            )
            assert r is not None
            tx.postings.append(Posting(r["id"], tx.id, account.id, direction, amount, account.currency, tx.created_at))
            deltas[account.id][0 if direction == Direction.DEBIT else 1] += amount
        for account_id in account_ids:
            debit, credit = deltas[account_id]
            self.c.execute(
                "UPDATE account_balances SET debits = debits + %s, credits = credits + %s, version = version + 1, "
                "updated_at = %s WHERE account_id = %s",
                (debit, credit, tx.created_at, account_id),
            )
        return tx

    def get_transaction(self, tx_id: str) -> LedgerTransaction | None:
        r = self._one("SELECT * FROM ledger_transactions WHERE id = %s", (tx_id,))
        if r is None:
            return None
        tx = _tx(r)
        tx.postings = [
            _posting(p) for p in self._all("SELECT * FROM postings WHERE transaction_id = %s ORDER BY id", (tx_id,))
        ]
        return tx

    def count_transactions(self) -> int:
        r = self._one("SELECT count(*) AS n FROM ledger_transactions")
        return int(r["n"]) if r else 0

    def verify_balances(self) -> list[dict[str, Any]]:
        rows = self._all(
            """SELECT b.account_id, b.debits AS cached_debits, b.credits AS cached_credits,
                      coalesce(sum(p.amount) FILTER (WHERE p.direction = 'DEBIT'), 0) AS debits,
                      coalesce(sum(p.amount) FILTER (WHERE p.direction = 'CREDIT'), 0) AS credits
                 FROM account_balances b LEFT JOIN postings p ON p.account_id = b.account_id
                GROUP BY b.account_id, b.debits, b.credits
               HAVING b.debits <> coalesce(sum(p.amount) FILTER (WHERE p.direction = 'DEBIT'), 0)
                   OR b.credits <> coalesce(sum(p.amount) FILTER (WHERE p.direction = 'CREDIT'), 0)"""
        )
        return [
            {
                "account_id": r["account_id"],
                "cached": [r["cached_debits"], r["cached_credits"]],
                "postings": [int(r["debits"]), int(r["credits"])],
            }
            for r in rows
        ]

    # ---- merchants and payments ---------------------------------------------------------------
    def insert_merchant(self, merchant: Merchant) -> None:
        r = self._one(
            "INSERT INTO merchants (id, name, fee_bps, fee_fixed, created_at) VALUES (%s, %s, %s, %s, %s) "
            "ON CONFLICT (id) DO NOTHING RETURNING id",
            (merchant.id, merchant.name, merchant.fee_bps, merchant.fee_fixed, merchant.created_at),
        )
        if r is None:
            raise AlreadyExists(f"merchant {merchant.id} already exists")

    def get_merchant(self, merchant_id: str) -> Merchant | None:
        r = self._one("SELECT * FROM merchants WHERE id = %s", (merchant_id,))
        return Merchant(r["id"], r["name"], r["fee_bps"], r["fee_fixed"], r["created_at"]) if r else None

    def list_merchants(self) -> list[Merchant]:
        return [
            Merchant(r["id"], r["name"], r["fee_bps"], r["fee_fixed"], r["created_at"])
            for r in self._all("SELECT * FROM merchants ORDER BY id")
        ]

    def insert_payment(self, p: Payment) -> None:
        self.c.execute(
            f"INSERT INTO payments ({PAYMENT_COLUMNS}) VALUES ({', '.join(['%s'] * 18)})",
            (
                p.id,
                p.merchant_id,
                p.amount,
                p.currency,
                p.state.value,
                p.customer_ref,
                p.description,
                p.created_at,
                p.updated_at,
                p.authorized_amount,
                p.captured_amount,
                p.refunded_amount,
                p.fee_amount,
                p.settled_amount,
                p.processor_ref,
                p.failure_reason,
                p.settled_at,
                p.version,
            ),
        )

    def update_payment(self, p: Payment) -> None:
        cur = self.c.execute(
            """UPDATE payments SET state = %s, updated_at = %s, authorized_amount = %s, captured_amount = %s,
                      refunded_amount = %s, fee_amount = %s, settled_amount = %s, processor_ref = %s,
                      failure_reason = %s, settled_at = %s, version = version + 1
                WHERE id = %s AND version = %s""",
            (
                p.state.value,
                p.updated_at,
                p.authorized_amount,
                p.captured_amount,
                p.refunded_amount,
                p.fee_amount,
                p.settled_amount,
                p.processor_ref,
                p.failure_reason,
                p.settled_at,
                p.id,
                p.version,
            ),
        )
        if cur.rowcount != 1:
            # Optimistic check on top of the row lock: should never fire, and if it does the
            # whole transaction rolls back rather than overwrite a newer version.
            raise ProblemError(409, "concurrent_modification", f"payment {p.id} changed concurrently; retry")
        p.version += 1

    def get_payment(self, payment_id: str, lock: bool = False) -> Payment | None:
        r = self._one(
            f"SELECT {PAYMENT_COLUMNS} FROM payments WHERE id = %s" + (" FOR UPDATE" if lock else ""), (payment_id,)
        )
        return _payment(r) if r else None

    def lock_payments(self, payment_ids: Sequence[str]) -> list[Payment]:
        ids = sorted(set(payment_ids))
        if not ids:
            return []
        return [
            _payment(r)
            for r in self._all(
                f"SELECT {PAYMENT_COLUMNS} FROM payments WHERE id = ANY(%s) ORDER BY id FOR UPDATE", (ids,)
            )
        ]

    def find_payment_by_processor_ref(self, ref: str) -> Payment | None:
        r = self._one(f"SELECT {PAYMENT_COLUMNS} FROM payments WHERE processor_ref = %s", (ref,))
        return _payment(r) if r else None

    def list_payments(self, state: PaymentState | None, merchant_id: str | None, limit: int) -> list[Payment]:
        where, params = [], []
        if state is not None:
            where.append("state = %s")
            params.append(state.value)
        if merchant_id is not None:
            where.append("merchant_id = %s")
            params.append(merchant_id)
        sql = f"SELECT {PAYMENT_COLUMNS} FROM payments"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY created_at DESC, id DESC LIMIT %s"
        return [_payment(r) for r in self._all(sql, (*params, limit))]

    def captured_unsettled(self) -> list[Payment]:
        return [
            _payment(r)
            for r in self._all(
                f"""SELECT {PAYMENT_COLUMNS} FROM payments
                 WHERE settled_at IS NULL AND captured_amount > 0
                   AND state IN ('CAPTURED', 'PARTIALLY_REFUNDED', 'REFUNDED')
                 ORDER BY created_at, id"""
            )
        ]

    def add_payment_event(self, e: PaymentEvent) -> None:
        self.c.execute(
            "INSERT INTO payment_events (id, payment_id, sequence, event_type, from_state, to_state, amount, "
            "ledger_transaction_id, occurred_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                e.id,
                e.payment_id,
                e.sequence,
                e.event_type,
                e.from_state.value if e.from_state else None,
                e.to_state.value,
                e.amount,
                e.ledger_transaction_id,
                e.occurred_at,
            ),
        )

    def payment_events(self, payment_id: str) -> list[PaymentEvent]:
        return [
            PaymentEvent(
                r["id"],
                r["payment_id"],
                r["sequence"],
                r["event_type"],
                PaymentState(r["from_state"]) if r["from_state"] else None,
                PaymentState(r["to_state"]),
                r["amount"],
                r["ledger_transaction_id"],
                r["occurred_at"],
            )
            for r in self._all("SELECT * FROM payment_events WHERE payment_id = %s ORDER BY sequence", (payment_id,))
        ]

    def add_refund(self, r: Refund) -> None:
        self.c.execute(
            "INSERT INTO refunds (id, payment_id, amount, reason, ledger_transaction_id, created_at) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (r.id, r.payment_id, r.amount, r.reason, r.ledger_transaction_id, r.created_at),
        )

    def payment_refunds(self, payment_id: str) -> list[Refund]:
        return [
            Refund(r["id"], r["payment_id"], r["amount"], r["reason"], r["ledger_transaction_id"], r["created_at"])
            for r in self._all("SELECT * FROM refunds WHERE payment_id = %s ORDER BY created_at, id", (payment_id,))
        ]

    def payment_transaction_ids(self, payment_id: str) -> list[str]:
        # Posting ids are a sequence, so they give the order in which transactions were
        # written even when two share a timestamp (authorize and capture in one call).
        return [
            r["id"]
            for r in self._all(
                """SELECT t.id FROM ledger_transactions t
                WHERE t.payment_id = %s
                ORDER BY t.created_at, (SELECT min(p.id) FROM postings p WHERE p.transaction_id = t.id)""",
                (payment_id,),
            )
        ]

    # ---- outbox, idempotency, reconciliation, statements --------------------------------------
    def add_outbox(self, record: OutboxRecord) -> None:
        from psycopg.types.json import Jsonb

        r = self._one(
            "INSERT INTO outbox (event_id, topic, key, event_type, payload, headers, created_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING id",
            (
                record.event_id,
                record.topic,
                record.key,
                record.event_type,
                Jsonb(record.payload),
                Jsonb(record.headers),
                record.created_at,
            ),
        )
        assert r is not None
        record.id = r["id"]

    def complete_idempotency(
        self, scope: str, key: str, lock_token: str, status: int, body: str, content_type: str, now: datetime
    ) -> None:
        cur = self.c.execute(
            "UPDATE idempotency_keys SET status = %s, response_status = %s, response_body = %s, content_type = %s "
            "WHERE scope = %s AND key = %s AND lock_token = %s AND status = %s",
            (IDEM_COMPLETED, status, body, content_type, scope, key, lock_token, IDEM_IN_PROGRESS),
        )
        if cur.rowcount != 1:
            raise LostIdempotencyLock()

    def reconciliation_lock(self) -> None:
        # Settlement files are processed one at a time: two runs of the same file must see
        # each other's stored hash, and overlapping files must not settle a payment twice.
        self.c.execute("SELECT pg_advisory_xact_lock(%s)", (RECONCILIATION_LOCK,))

    def _rec(self, r: dict[str, Any] | None) -> Reconciliation | None:
        if r is None:
            return None
        return Reconciliation(r["id"], r["file_sha256"].strip(), r["created_at"], json.loads(r["report"]))

    def reconciliation_by_hash(self, sha256: str) -> Reconciliation | None:
        return self._rec(self._one("SELECT * FROM reconciliations WHERE file_sha256 = %s", (sha256,)))

    def get_reconciliation(self, rec_id: str) -> Reconciliation | None:
        return self._rec(self._one("SELECT * FROM reconciliations WHERE id = %s", (rec_id,)))

    def list_reconciliations(self, limit: int) -> list[Reconciliation]:
        rows = self._all("SELECT * FROM reconciliations ORDER BY created_at DESC, id DESC LIMIT %s", (limit,))
        return [rec for rec in (self._rec(r) for r in rows) if rec is not None]

    def insert_reconciliation(self, rec: Reconciliation) -> None:
        from ..jsonutil import to_json

        r = self._one(
            "INSERT INTO reconciliations (id, file_sha256, created_at, report) VALUES (%s, %s, %s, %s) "
            "ON CONFLICT (file_sha256) DO NOTHING RETURNING id",
            (rec.id, rec.file_sha256, rec.created_at, to_json(rec.report)),
        )
        if r is None:
            raise AlreadyExists(f"settlement file {rec.file_sha256} was already reconciled")

    def statements(self, merchant_id: str) -> list[dict[str, Any]]:
        rows = self._all(
            f"SELECT merchant_id, currency, day, {', '.join(STATEMENT_FIELDS)} FROM merchant_statements "
            "WHERE merchant_id = %s ORDER BY day, currency",
            (merchant_id,),
        )
        out = []
        for r in rows:
            row = {
                "merchant_id": r["merchant_id"],
                "currency": r["currency"].strip(),
                "day": r["day"].isoformat(),
                **{c: int(r[c]) for c in STATEMENT_FIELDS},
            }
            row["net_payable"] = net_payable(row)
            out.append(row)
        return out
