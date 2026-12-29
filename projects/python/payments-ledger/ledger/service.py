# The ledger service: accounts, merchants, the payment state machine with its double-entry
# effects, the transactional outbox, the trial balance and reconciliation of settlement files.
#
# Author: Animesh Kumar Dubey

"""Every mutating call runs inside ONE unit of work (one database transaction): the payment
row, its state event, the ledger postings, the cached balances, the outbox row and the
completed idempotency record commit together or not at all.

Ledger effects (D = debit, C = credit):

=========  =================================================================================
authorize  D auth:receivable, C auth:holds (the authorized amount)
void       D auth:holds, C auth:receivable (reverses the hold; nothing if there was none)
capture    D auth:holds, C auth:receivable (whole authorized amount, releasing the hold);
           D cash:clearing amount; C merchant:<id> amount - fee; C revenue:fees fee
refund     D merchant:<id> amount, C cash:clearing amount (the fee is not returned)
settle     D bank:settlement, C cash:clearing (the captured amount, from reconciliation)
=========  =================================================================================
"""

from __future__ import annotations

import hashlib
import logging
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from .auth import LOCAL, Actor
from .config import Settings
from .domain import (
    SYSTEM_ACCOUNTS,
    AccountType,
    Action,
    Direction,
    PaymentState,
    TxType,
    allowed_actions,
    merchant_account_code,
    next_state,
)
from .errors import ProblemError, not_found, validation
from .events import PAYMENT_EVENT_SCHEMA
from .events.codec import payment_event_headers
from .idempotency import JSON, IdemTicket
from .ids import IdGenerator, utc_now
from .jsonutil import to_json, ts
from .logging_setup import log_fields
from .metrics import Metrics
from .money import CURRENCIES, MAX_AMOUNT, capture_fee, format_minor
from .processor import PaymentProcessor, SimulatedProcessor
from .reconciliation import OUTCOMES, SettlementRow, canonical_uuid, parse_settlement_file
from .store.base import Store, UnitOfWork
from .store.models import (
    Account,
    LedgerTransaction,
    Merchant,
    OutboxRecord,
    Payment,
    PaymentEvent,
    Reconciliation,
    Refund,
)
from .views import (
    account_view,
    balance_view,
    merchant_view,
    payment_detail,
    payment_summary,
    posting_view,
    transaction_view,
)

logger = logging.getLogger(__name__)

ACCOUNT_CODE = re.compile(r"^[a-z][a-z0-9_-]*(:[a-z0-9_.-]+)*$")
MERCHANT_ID = re.compile(r"^[a-z0-9][a-z0-9_-]{1,62}$")
RESERVED_CODES = {code for code, _ in SYSTEM_ACCOUNTS}
EVENT_SCHEMA_VERSION = 1
PLATFORM_SCOPE = "@platform"  # not a valid merchant id, so no merchant shares these keys
WRONG_REF = "processor_ref is not the one of this payment_id"
SETTLEABLE = (PaymentState.CAPTURED, PaymentState.PARTIALLY_REFUNDED, PaymentState.REFUNDED)


def illegal_transition(payment: Payment, action: str) -> ProblemError:
    return ProblemError(
        409,
        "illegal_transition",
        f"payment {payment.id} is {payment.state.value}; {action} is not allowed from that state",
        payment_id=payment.id,
        state=payment.state.value,
        action=action,
    )


def invalid_amount(detail: str, **extra: Any) -> ProblemError:
    return ProblemError(422, "invalid_amount", detail, **extra)


@dataclass
class _Ctx:
    """One unit of work, who asked for it, and what to do once it has committed (metrics, logs)."""

    work: UnitOfWork
    now: datetime
    by: Actor
    after_commit: list[Callable[[], None]] = field(default_factory=list)


class LedgerService:
    def __init__(
        self,
        store: Store,
        settings: Settings,
        metrics: Metrics | None = None,
        ids: IdGenerator | None = None,
        clock: Callable[[], datetime] | None = None,
        processor: PaymentProcessor | None = None,
    ) -> None:
        self.store = store
        self.settings = settings
        self.metrics = metrics or Metrics()
        self.ids = ids or IdGenerator()
        self.clock = clock or utc_now
        self.processor = processor or SimulatedProcessor(settings.processor_max_amount)

    # ---- unit of work helpers ---------------------------------------------------------------
    def _mutate(
        self, idem: IdemTicket | None, fn: Callable[[_Ctx], tuple[int, dict[str, Any]]], by: Actor = LOCAL
    ) -> tuple[int, dict[str, Any]]:
        with self.store.uow() as work:
            ctx = _Ctx(work, self.clock(), by)
            status, body = fn(ctx)
            if idem is not None:
                # Same transaction as the effects: a crash cannot leave effects without a
                # stored response (which would let a retry run them twice) or the reverse.
                work.complete_idempotency(idem.scope, idem.key, idem.lock_token, status, to_json(body), JSON, ctx.now)
            work.flush_balances()  # last, so shared balance rows are locked only until the commit
        for action in ctx.after_commit:
            action()
        return status, body

    def _read(self, fn: Callable[[UnitOfWork], Any]) -> Any:
        with self.store.uow() as work:
            return fn(work)

    def _system(self, work: UnitOfWork, code: str, currency: str) -> Account:
        account = work.find_account(code, currency)
        if account is None:  # migrations seed every system account; this is a deployment bug
            raise ProblemError(500, "internal_error", f"system account {code} ({currency}) is missing")
        return account

    def _post(
        self,
        ctx: _Ctx,
        tx_type: TxType,
        payment_id: str | None,
        description: str,
        lines: list[tuple[Account, Direction, int]],
        reverses: str | None = None,
        defer_balances: bool = False,
    ) -> LedgerTransaction:
        lines = [line for line in lines if line[2] != 0]  # a zero fee line is simply left out
        tx = LedgerTransaction(self.ids.new(), tx_type.value, payment_id, reverses, description, ctx.now)
        ctx.work.post(tx, lines, defer_balances)
        ctx.after_commit.append(lambda: self.metrics.inc("ledger_transactions_total", type=tx_type.value))
        return tx

    def _transition(
        self,
        ctx: _Ctx,
        payment: Payment,
        action: Action | None,
        amount: int,
        tx: LedgerTransaction | None,
        fee: int = 0,
        event_state: PaymentState | None = None,
    ) -> PaymentEvent:
        """Move ``payment`` along the transition table (or record a state-preserving event when
        ``action`` is None) and write its event and outbox row in the same unit of work."""
        from_state: PaymentState | None = payment.state
        if event_state == PaymentState.CREATED:
            from_state, to_state, event_name = None, PaymentState.CREATED, "payment.created"
        elif action is None:
            # Settlement of a payment that was refunded before the processor settled it.
            to_state, event_name = payment.state, "payment.settled"
        else:
            target = next_state(payment.state, action)
            if target is None:
                raise illegal_transition(payment, action.value)
            to_state = target
            event_name = "payment." + to_state.value.lower()
        payment.state = to_state
        payment.updated_at = ctx.now
        sequence = len(ctx.work.payment_events(payment.id)) + 1
        event = PaymentEvent(
            self.ids.new(),
            payment.id,
            sequence,
            event_name,
            from_state,
            to_state,
            amount,
            tx.id if tx else None,
            ctx.now,
            ctx.by.id,
            ctx.by.name,
        )
        ctx.work.add_payment_event(event)
        payload = {
            "event_id": event.id,
            "event_type": event_name,
            "payment_id": payment.id,
            "merchant_id": payment.merchant_id,
            "sequence": sequence,
            "from_state": from_state.value if from_state else None,
            "to_state": to_state.value,
            "amount": amount,
            "currency": payment.currency,
            "fee": fee,
            "ledger_transaction_id": event.ledger_transaction_id,
            "authorized_amount": payment.authorized_amount,
            "captured_amount": payment.captured_amount,
            "refunded_amount": payment.refunded_amount,
            "failure_reason": payment.failure_reason,
            "occurred_at": ts(ctx.now),
        }
        headers = payment_event_headers(payload, EVENT_SCHEMA_VERSION, f"ledger-py/{self.settings.replica_id}")
        ctx.work.add_outbox(
            OutboxRecord(
                0, event.id, self.settings.topic_payment_events, payment.id, event_name, payload, headers, ctx.now
            )
        )
        logger.info(
            "payment transition",
            extra=log_fields(
                payment_id=payment.id,
                merchant_id=payment.merchant_id,
                event_type=event_name,
                from_state=payload["from_state"],
                to_state=to_state.value,
                amount=amount,
                ledger_transaction_id=event.ledger_transaction_id,
                by=ctx.by.name,
            ),
        )
        return event

    def _detail(self, work: UnitOfWork, payment: Payment, with_names: bool = False) -> dict[str, Any]:
        return payment_detail(
            payment,
            work.payment_events(payment.id),
            work.payment_refunds(payment.id),
            work.payment_transaction_ids(payment.id),
            with_names,
        )

    def _locked_payment(self, work: UnitOfWork, payment_id: str) -> Payment:
        known = canonical_uuid(payment_id)
        payment = work.get_payment(known, lock=True) if known else None
        if payment is None:
            raise not_found("payment", payment_id)
        return payment

    # ---- accounts -----------------------------------------------------------------------------
    def create_account(
        self, code: str, type_: str, currency: str, idem: IdemTicket | None = None
    ) -> tuple[int, dict[str, Any]]:
        if not ACCOUNT_CODE.fullmatch(code) or len(code) > 120:
            raise validation(
                "code must look like 'kind:name' (lower case letters, digits, _ - . :)",
                [{"field": "code", "value": code}],
            )
        if code in RESERVED_CODES or code.startswith("merchant:"):
            raise validation(
                f"code {code} is reserved for system or merchant accounts", [{"field": "code", "value": code}]
            )
        self._check_currency(currency)
        try:
            account_type = AccountType(type_)
        except ValueError:
            raise validation(f"type must be one of {', '.join(t.value for t in AccountType)}") from None

        def run(ctx: _Ctx) -> tuple[int, dict[str, Any]]:
            account = Account(self.ids.new(), code, account_type, currency, False, ctx.now)
            ctx.work.insert_account(account)
            logger.info("account created", extra=log_fields(account_id=account.id, code=code, currency=currency))
            return 201, account_view(account)

        return self._mutate(idem, run)

    def get_account(self, account_id: str) -> dict[str, Any]:
        account = self._read(lambda w: w.get_account(account_id))
        if account is None:
            raise not_found("account", account_id)
        return account_view(account)

    def account_balance(self, account_id: str) -> dict[str, Any]:
        def run(w: UnitOfWork) -> dict[str, Any]:
            account = w.get_account(account_id)
            if account is None:
                raise not_found("account", account_id)
            return balance_view(account, w.get_balance(account_id))

        return self._read(run)

    def account_postings(self, account_id: str, limit: int = 50) -> dict[str, Any]:
        if not 1 <= limit <= 500:
            raise validation("limit must be between 1 and 500")

        def run(w: UnitOfWork) -> dict[str, Any]:
            account = w.get_account(account_id)
            if account is None:
                raise not_found("account", account_id)
            rows = w.list_postings(account_id, limit)
            return {
                "account_id": account_id,
                "code": account.code,
                "limit": limit,
                "postings": [posting_view(p, tx) for p, tx in rows],
            }

        return self._read(run)

    # ---- merchants ----------------------------------------------------------------------------
    def create_merchant(
        self, merchant_id: str, name: str, fee_bps: int | None, fee_fixed: int | None, idem: IdemTicket | None = None
    ) -> tuple[int, dict[str, Any]]:
        if not MERCHANT_ID.fullmatch(merchant_id):
            raise validation(
                "id must be 2 to 63 characters: lower case letters, digits, _ and -",
                [{"field": "id", "value": merchant_id}],
            )
        bps = self.settings.default_fee_bps if fee_bps is None else fee_bps
        fixed = self.settings.default_fee_fixed if fee_fixed is None else fee_fixed
        if not 0 <= bps <= 10_000 or not 0 <= fixed <= 1_000_000:
            raise validation("fee_bps must be 0..10000 and fee_fixed 0..1000000 minor units")

        def run(ctx: _Ctx) -> tuple[int, dict[str, Any]]:
            merchant = Merchant(merchant_id, name, bps, fixed, ctx.now)
            ctx.work.insert_merchant(merchant)
            # One payable (LIABILITY) account per supported currency, created with the merchant
            # so captures never race to create it.
            accounts = []
            for currency in CURRENCIES:
                account = Account(
                    self.ids.new(), merchant_account_code(merchant_id), AccountType.LIABILITY, currency, False, ctx.now
                )
                ctx.work.insert_account(account)
                accounts.append(account)
            logger.info("merchant created", extra=log_fields(merchant_id=merchant_id, fee_bps=bps, fee_fixed=fixed))
            return 201, merchant_view(merchant, accounts)

        return self._mutate(idem, run)

    def merchant_scope(self, merchant_id: str) -> str:
        if not MERCHANT_ID.fullmatch(merchant_id):  # so it can never be PLATFORM_SCOPE
            raise not_found("merchant", merchant_id)
        return merchant_id

    def payment_scope(self, payment_id: str, by: Actor = LOCAL) -> str:
        """Idempotency scope of a payment action: the payment's merchant. For a merchant's own
        system, another merchant's payment does not exist; that is settled here, before the
        key is used, so a repeated key never brings back another merchant's answer."""
        known = canonical_uuid(payment_id)
        payment = self._read(lambda w: w.get_payment(known)) if known else None
        if not by.may_know(payment.merchant_id if payment else None):
            raise not_found("payment", payment_id)
        return payment.merchant_id if payment else PLATFORM_SCOPE

    # ---- payments -----------------------------------------------------------------------------
    def create_payment(
        self,
        merchant_id: str,
        amount: int,
        currency: str,
        customer_ref: str,
        description: str,
        capture: bool = False,
        idem: IdemTicket | None = None,
        by: Actor = LOCAL,
    ) -> tuple[int, dict[str, Any]]:
        """Create a payment and authorize it in the same call (and capture it when asked).
        A decline leaves the payment FAILED with its reason; the response is still 201
        because the payment resource was created."""
        self._check_amount(amount)
        self._check_currency(currency)

        def run(ctx: _Ctx) -> tuple[int, dict[str, Any]]:
            w = ctx.work
            merchant = w.get_merchant(merchant_id)
            if merchant is None:
                raise not_found("merchant", merchant_id)
            payment = Payment(
                self.ids.new(),
                merchant_id,
                amount,
                currency,
                PaymentState.CREATED,
                customer_ref,
                description,
                ctx.now,
                ctx.now,
            )
            w.insert_payment(payment)
            self._transition(ctx, payment, None, 0, None, event_state=PaymentState.CREATED)
            auth = self.processor.authorize(payment.id, amount, currency, customer_ref)
            if not auth.approved:
                payment.failure_reason = auth.decline_reason
                self._transition(ctx, payment, Action.FAIL, 0, None)
                w.update_payment(payment)
                ctx.after_commit.append(
                    lambda: logger.info(
                        "payment declined", extra=log_fields(payment_id=payment.id, reason=auth.decline_reason)
                    )
                )
                return 201, self._detail(w, payment)
            if capture:
                # Two journal entries follow in this transaction: lock the balance rows of
                # both now, in id order. Locking them entry by entry could deadlock with a
                # plain capture, which takes all five at once.
                accounts = self._capture_accounts(w, merchant, currency)
                w.lock_balances([a.id for a in accounts.values()])
            tx = self._post(
                ctx,
                TxType.AUTHORIZE,
                payment.id,
                f"authorize {payment.id}",
                [
                    (self._system(w, "auth:receivable", currency), Direction.DEBIT, amount),
                    (self._system(w, "auth:holds", currency), Direction.CREDIT, amount),
                ],
            )
            payment.authorized_amount = amount
            payment.processor_ref = auth.processor_ref
            self._transition(ctx, payment, Action.AUTHORIZE, amount, tx)
            if capture:
                self._capture(ctx, payment, merchant, amount)
            w.update_payment(payment)
            return 201, self._detail(w, payment)

        return self._mutate(idem, run, by)

    def _capture_accounts(self, w: UnitOfWork, merchant: Merchant, currency: str) -> dict[str, Account]:
        """Every account a capture posts to (an authorization uses the two auth accounts)."""
        merchant_account = w.find_account(merchant_account_code(merchant.id), currency)
        if merchant_account is None:
            raise ProblemError(500, "internal_error", f"merchant account for {merchant.id} ({currency}) is missing")
        codes = ("auth:holds", "auth:receivable", "cash:clearing", "revenue:fees")
        return {"merchant": merchant_account, **{code: self._system(w, code, currency) for code in codes}}

    def _capture(self, ctx: _Ctx, payment: Payment, merchant: Merchant, amount: int) -> None:
        if next_state(payment.state, Action.CAPTURE) is None:
            raise illegal_transition(payment, "capture")
        if not 0 < amount <= payment.authorized_amount:
            raise invalid_amount(
                f"capture amount must be 1..{payment.authorized_amount} (the authorized amount)",
                authorized_amount=payment.authorized_amount,
            )
        fee = capture_fee(amount, merchant.fee_bps, merchant.fee_fixed)
        accounts = self._capture_accounts(ctx.work, merchant, payment.currency)
        held = payment.authorized_amount
        tx = self._post(
            ctx,
            TxType.CAPTURE,
            payment.id,
            f"capture {payment.id}",
            [
                (accounts["auth:holds"], Direction.DEBIT, held),
                (accounts["auth:receivable"], Direction.CREDIT, held),
                (accounts["cash:clearing"], Direction.DEBIT, amount),
                (accounts["merchant"], Direction.CREDIT, amount - fee),
                (accounts["revenue:fees"], Direction.CREDIT, fee),
            ],
        )
        payment.captured_amount = amount
        payment.fee_amount = fee
        self._transition(ctx, payment, Action.CAPTURE, amount, tx, fee=fee)

    def capture(
        self, payment_id: str, amount: int | None = None, idem: IdemTicket | None = None, by: Actor = LOCAL
    ) -> tuple[int, dict[str, Any]]:
        if amount is not None:
            self._check_amount(amount)

        def run(ctx: _Ctx) -> tuple[int, dict[str, Any]]:
            payment = self._locked_payment(ctx.work, payment_id)
            merchant = ctx.work.get_merchant(payment.merchant_id)
            assert merchant is not None
            self._capture(ctx, payment, merchant, payment.authorized_amount if amount is None else amount)
            ctx.work.update_payment(payment)
            return 200, self._detail(ctx.work, payment)

        return self._mutate(idem, run, by)

    def void(self, payment_id: str, idem: IdemTicket | None = None, by: Actor = LOCAL) -> tuple[int, dict[str, Any]]:
        def run(ctx: _Ctx) -> tuple[int, dict[str, Any]]:
            w = ctx.work
            payment = self._locked_payment(w, payment_id)
            if next_state(payment.state, Action.VOID) is None:
                raise illegal_transition(payment, "void")
            tx = None
            if payment.authorized_amount > 0:
                auth_tx = next((t for t in w.payment_transaction_ids(payment.id)), None)
                held = payment.authorized_amount
                tx = self._post(
                    ctx,
                    TxType.VOID,
                    payment.id,
                    f"void {payment.id}",
                    [
                        (self._system(w, "auth:holds", payment.currency), Direction.DEBIT, held),
                        (self._system(w, "auth:receivable", payment.currency), Direction.CREDIT, held),
                    ],
                    reverses=auth_tx,
                )
            self._transition(ctx, payment, Action.VOID, payment.authorized_amount, tx)
            w.update_payment(payment)
            return 200, self._detail(w, payment)

        return self._mutate(idem, run, by)

    def refund(
        self, payment_id: str, amount: int, reason: str, idem: IdemTicket | None = None, by: Actor = LOCAL
    ) -> tuple[int, dict[str, Any]]:
        self._check_amount(amount)

        def run(ctx: _Ctx) -> tuple[int, dict[str, Any]]:
            w = ctx.work
            payment = self._locked_payment(w, payment_id)
            if next_state(payment.state, Action.REFUND_PARTIAL) is None:
                raise illegal_transition(payment, "refund")
            remaining = payment.captured_amount - payment.refunded_amount
            if amount > remaining:
                raise invalid_amount(
                    f"refund of {amount} exceeds the refundable {remaining}", refundable_amount=remaining
                )
            cur = payment.currency
            merchant_account = w.find_account(merchant_account_code(payment.merchant_id), cur)
            assert merchant_account is not None
            tx = self._post(
                ctx,
                TxType.REFUND,
                payment.id,
                f"refund {payment.id}: {reason}"[:200],
                [
                    (merchant_account, Direction.DEBIT, amount),
                    (self._system(w, "cash:clearing", cur), Direction.CREDIT, amount),
                ],
            )
            payment.refunded_amount += amount
            action = Action.REFUND_FULL if payment.refunded_amount == payment.captured_amount else Action.REFUND_PARTIAL
            w.add_refund(Refund(self.ids.new(), payment.id, amount, reason, tx.id, ctx.now))
            self._transition(ctx, payment, action, amount, tx)
            w.update_payment(payment)
            return 201, self._detail(w, payment)

        return self._mutate(idem, run, by)

    def get_payment(self, payment_id: str, by: Actor = LOCAL) -> dict[str, Any]:
        """For a merchant's own system: only its own payments, and without the names of the people."""

        def run(w: UnitOfWork) -> dict[str, Any]:
            known = canonical_uuid(payment_id)
            payment = w.get_payment(known) if known else None
            if payment is None or not by.may_know(payment.merchant_id):
                raise not_found("payment", payment_id)
            return self._detail(w, payment, with_names=not by.merchant_only)

        return self._read(run)

    def list_payments(
        self, state: str | None = None, merchant_id: str | None = None, limit: int = 100
    ) -> dict[str, Any]:
        if not 1 <= limit <= 1000:
            raise validation("limit must be between 1 and 1000")
        if merchant_id and "\x00" in merchant_id:
            raise validation("merchant_id must not contain a NUL character")
        parsed = None
        if state:
            try:
                parsed = PaymentState(state.upper())
            except ValueError:
                raise validation(f"state must be one of {', '.join(s.value for s in PaymentState)}") from None
        rows = self._read(lambda w: w.list_payments(parsed, merchant_id, limit))
        return {"items": [payment_summary(p) for p in rows], "count": len(rows), "limit": limit}

    # ---- ledger -------------------------------------------------------------------------------
    def get_transaction(self, tx_id: str) -> dict[str, Any]:
        def run(w: UnitOfWork) -> dict[str, Any]:
            tx = w.get_transaction(tx_id)
            if tx is None:
                raise not_found("ledger transaction", tx_id)
            accounts = {p.account_id: w.get_account(p.account_id) for p in tx.postings}
            return transaction_view(tx, {k: v for k, v in accounts.items() if v is not None})

        return self._read(run)

    def trial_balance(self) -> dict[str, Any]:
        """Per currency: every account with activity, its debit or credit balance, and the
        column totals. Double entry guarantees the columns are equal; ``balanced`` says so."""

        def run(w: UnitOfWork) -> dict[str, Any]:
            balances = w.all_balances()
            per_currency: dict[str, dict[str, Any]] = {}
            for account in w.list_accounts():
                bal = balances.get(account.id)
                if bal is None or (bal.debits == 0 and bal.credits == 0):
                    continue
                cur = per_currency.setdefault(
                    account.currency,
                    {
                        "currency": account.currency,
                        "total_debits": 0,
                        "total_credits": 0,
                        "debit_balances": 0,
                        "credit_balances": 0,
                        "accounts": [],
                    },
                )
                net = bal.debits - bal.credits
                cur["total_debits"] += bal.debits
                cur["total_credits"] += bal.credits
                cur["debit_balances"] += max(net, 0)
                cur["credit_balances"] += max(-net, 0)
                cur["accounts"].append(
                    {
                        "account_id": account.id,
                        "code": account.code,
                        "type": account.type.value,
                        "debits": bal.debits,
                        "credits": bal.credits,
                        "debit_balance": max(net, 0),
                        "credit_balance": max(-net, 0),
                    }
                )
            currencies = []
            for code in sorted(per_currency):
                cur = per_currency[code]
                cur["balanced"] = (
                    cur["total_debits"] == cur["total_credits"] and cur["debit_balances"] == cur["credit_balances"]
                )
                currencies.append(cur)
            return {
                "as_of": ts(self.clock()),
                "balanced": all(c["balanced"] for c in currencies),
                "transaction_count": w.count_transactions(),
                "currencies": currencies,
            }

        return self._read(run)

    def verify_balances(self) -> list[dict[str, Any]]:
        """Cached balances that differ from the sum of their postings (empty when healthy)."""
        return self._read(lambda w: w.verify_balances())

    # ---- reconciliation -----------------------------------------------------------------------
    def reconcile(self, data: bytes, idem: IdemTicket | None = None, by: Actor = LOCAL) -> tuple[int, dict[str, Any]]:
        """Match a processor settlement file against the ledger. The file's SHA-256 is stored
        with the report: the same file again returns the stored report (200) and changes
        nothing, whatever Idempotency-Key it comes with. The file is settled in one
        transaction, all or nothing; ``settled_at`` of the payments and the settlement
        postings carry the time of this call, not the file's ``settled_at``."""
        sha = hashlib.sha256(data).hexdigest()
        rows = parse_settlement_file(data)

        def run(ctx: _Ctx) -> tuple[int, dict[str, Any]]:
            w = ctx.work
            w.reconciliation_lock()  # one reconciliation at a time; see the store for why
            existing = w.reconciliation_by_hash(sha)
            if existing is not None:
                ctx.after_commit.append(lambda: self.metrics.inc("ledger_reconciliations_total", run="replayed"))
                return 200, existing.report
            report = self._reconcile(ctx, sha, rows)
            w.insert_reconciliation(Reconciliation(report["id"], sha, ctx.now, report, ctx.by.id, ctx.by.name))
            summary = report["summary"]

            def done() -> None:
                self.metrics.inc("ledger_reconciliations_total", run="new")
                for outcome, count in summary.items():
                    if count:
                        self.metrics.inc("ledger_reconciliation_outcomes_total", count, outcome=outcome)
                logger.info(
                    "reconciliation finished",
                    extra=log_fields(reconciliation_id=report["id"], file_sha256=sha, by=by.name, **summary),
                )

            ctx.after_commit.append(done)
            return 201, report

        return self._mutate(idem, run, by)

    def _resolve(self, w: UnitOfWork, rows: list[SettlementRow]) -> list[tuple[SettlementRow, str | None, str]]:
        """The payment each row leads to, by payment_id, then by processor_ref; or None and why."""
        ids = {row.payment_id: canonical_uuid(row.payment_id) for row in rows if row.payment_id}
        refs = {row.processor_ref for row in rows if row.processor_ref}
        own_ref = dict(w.payment_refs([i for i in ids.values() if i], list(refs)))
        by_ref = {ref: payment_id for payment_id, ref in own_ref.items()}
        out: list[tuple[SettlementRow, str | None, str]] = []
        for row in rows:
            by_id = ids.get(row.payment_id) or ""
            payment_id = by_id if by_id in own_ref else by_ref.get(row.processor_ref) if row.processor_ref else None
            if payment_id is None:
                out.append((row, None, "no payment with this id or processor_ref"))
            elif row.processor_ref and own_ref.get(by_id) not in (None, row.processor_ref):
                # Another payment's reference or nobody's: settling would hide that one of the two is wrong.
                out.append((row, None, WRONG_REF))
            else:
                out.append((row, payment_id, ""))
        return out

    def _reconcile(self, ctx: _Ctx, sha: str, rows: list[SettlementRow]) -> dict[str, Any]:
        w = ctx.work
        resolved = self._resolve(w, rows)
        # Lock every referenced payment in id order (the same order everywhere, so two
        # transactions can never wait on each other in a cycle), then work on fresh copies.
        locked = {p.id: p for p in w.lock_payments([pid for _, pid, _ in resolved if pid is not None])}
        accounts: dict[str, tuple[Account, Account]] = {}  # bank and clearing per currency, looked up once
        seen: set[str] = set()
        report_rows: list[dict[str, Any]] = []
        settled_amounts: dict[str, int] = {}
        settlement_txs = 0
        for row, payment_id, problem in resolved:
            payment = locked.get(payment_id) if payment_id else None
            identity = payment.id if payment else f"ref:{row.processor_ref or row.payment_id}"
            if problem == WRONG_REF:
                identity = f"line:{row.line}"  # it identifies no payment, so it is no duplicate of one
            out: dict[str, Any] = {
                "line": row.line,
                "outcome": "",
                "payment_id": payment.id if payment else (row.payment_id or None),
                "processor_ref": row.processor_ref or None,
                "file_amount": row.amount,
                "ledger_amount": None,
                "currency": row.currency,
                "ledger_currency": payment.currency if payment else None,
                "ledger_transaction_id": None,
                "detail": "",
            }
            if payment is not None:
                out["ledger_amount"] = payment.captured_amount
            if identity in seen:
                out["outcome"], out["detail"] = "duplicate_in_file", "an earlier line already referenced this payment"
            elif payment is None:
                out["outcome"], out["detail"] = "missing_in_ledger", problem
            elif payment.currency != row.currency:
                out["outcome"], out["detail"] = "currency_mismatch", f"ledger currency is {payment.currency}"
            elif payment.settled_at is not None or payment.state == PaymentState.SETTLED:
                out["outcome"], out["detail"] = "already_settled", f"settled at {ts(payment.settled_at)}"
            elif payment.captured_amount == 0 or payment.state not in SETTLEABLE:
                out["outcome"] = "missing_in_ledger"
                out["detail"] = f"payment is {payment.state.value}; the ledger has no capture to settle"
            elif row.amount != payment.captured_amount:
                out["outcome"] = "amount_mismatch"
                out["detail"] = f"file {row.amount} != captured {payment.captured_amount}"
            else:
                if payment.currency not in accounts:
                    accounts[payment.currency] = (
                        self._system(w, "bank:settlement", payment.currency),
                        self._system(w, "cash:clearing", payment.currency),
                    )
                bank, clearing = accounts[payment.currency]
                tx = self._post(
                    ctx,
                    TxType.SETTLE,
                    payment.id,
                    f"settle {payment.id}",
                    [
                        (bank, Direction.DEBIT, row.amount),
                        (clearing, Direction.CREDIT, row.amount),
                    ],
                    defer_balances=True,
                )
                payment.settled_amount = row.amount
                payment.settled_at = ctx.now
                if payment.state == PaymentState.CAPTURED:
                    self._transition(ctx, payment, Action.SETTLE, row.amount, tx)
                else:
                    # Refunded before the processor settled it: the money still moves from
                    # clearing to the bank, but the state stays (refunds are the later fact).
                    self._transition(ctx, payment, None, row.amount, tx)
                w.update_payment(payment)
                settled_amounts[payment.currency] = settled_amounts.get(payment.currency, 0) + row.amount
                settlement_txs += 1
                out["outcome"], out["ledger_transaction_id"] = "matched", tx.id
                out["detail"] = "settled"
            seen.add(identity)
            report_rows.append(out)
        for payment in w.captured_unsettled():
            if payment.id in seen:
                continue
            report_rows.append(
                {
                    "line": None,
                    "outcome": "missing_in_file",
                    "payment_id": payment.id,
                    "processor_ref": payment.processor_ref,
                    "file_amount": None,
                    "ledger_amount": payment.captured_amount,
                    "currency": None,
                    "ledger_currency": payment.currency,
                    "ledger_transaction_id": None,
                    "detail": f"captured ({payment.state.value}) but not in the file",
                }
            )
        summary = dict.fromkeys(OUTCOMES, 0)
        for r in report_rows:
            summary[r["outcome"]] += 1
        return {
            "id": self.ids.new(),
            "file_sha256": sha,
            "created_at": ts(ctx.now),
            "row_count": len(rows),
            "summary": summary,
            "settled_amounts": dict(sorted(settled_amounts.items())),
            "settlement_transaction_count": settlement_txs,
            "rows": report_rows,
        }

    def get_reconciliation(self, rec_id: str) -> dict[str, Any]:
        rec = self._read(lambda w: w.get_reconciliation(rec_id))
        if rec is None:
            raise not_found("reconciliation", rec_id)
        return {**rec.report, "by": rec.actor_name}

    # ---- statements (Kafka projection) --------------------------------------------------------
    def statements(self, merchant_id: str) -> list[dict[str, Any]]:
        return self._read(lambda w: w.statements(merchant_id))

    # ---- validation helpers -------------------------------------------------------------------
    @staticmethod
    def _check_amount(amount: int) -> None:
        if not isinstance(amount, int) or isinstance(amount, bool) or not 0 < amount <= MAX_AMOUNT:
            raise invalid_amount(f"amount must be an integer of minor units in 1..{MAX_AMOUNT}")

    @staticmethod
    def _check_currency(currency: str) -> None:
        if currency not in CURRENCIES:
            raise validation(
                f"currency must be one of {', '.join(CURRENCIES)}", [{"field": "currency", "value": currency}]
            )


def describe(payment: dict[str, Any]) -> str:
    """One line for logs and the demo."""
    return f"{payment['id'][:8]} {payment['state']:<18} {format_minor(payment['amount'], payment['currency'])}"


__all__ = ["LedgerService", "PAYMENT_EVENT_SCHEMA", "allowed_actions"]
