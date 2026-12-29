# Plain dataclasses for the ledger's records, shared by both stores and the service.
#
# Author: Animesh Kumar Dubey

"""Records as the service sees them. Times are timezone-aware UTC datetimes and amounts are
integers in minor units."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from ..domain import AccountType, Direction, PaymentState


@dataclass
class Account:
    id: str
    code: str
    type: AccountType
    currency: str
    system: bool
    created_at: datetime


@dataclass
class Balance:
    account_id: str
    debits: int = 0
    credits: int = 0
    version: int = 0
    updated_at: datetime | None = None


@dataclass
class Merchant:
    id: str
    name: str
    fee_bps: int
    fee_fixed: int
    created_at: datetime


@dataclass
class Payment:
    id: str
    merchant_id: str
    amount: int
    currency: str
    state: PaymentState
    customer_ref: str
    description: str
    created_at: datetime
    updated_at: datetime
    authorized_amount: int = 0
    captured_amount: int = 0
    refunded_amount: int = 0
    fee_amount: int = 0
    settled_amount: int = 0
    processor_ref: str | None = None
    failure_reason: str | None = None
    settled_at: datetime | None = None
    version: int = 0


@dataclass
class PaymentEvent:
    id: str
    payment_id: str
    sequence: int
    event_type: str
    from_state: PaymentState | None
    to_state: PaymentState
    amount: int
    ledger_transaction_id: str | None
    occurred_at: datetime
    actor_id: str | None = None  # who took the step; None for steps from before there was a sign-in
    actor_name: str | None = None


@dataclass
class Refund:
    id: str
    payment_id: str
    amount: int
    reason: str
    ledger_transaction_id: str
    created_at: datetime


@dataclass
class Posting:
    id: int
    transaction_id: str
    account_id: str
    direction: Direction
    amount: int
    currency: str
    created_at: datetime


@dataclass
class LedgerTransaction:
    id: str
    type: str
    payment_id: str | None
    reverses_transaction_id: str | None
    description: str
    created_at: datetime
    postings: list[Posting] = field(default_factory=list)


@dataclass
class OutboxRecord:
    id: int
    event_id: str
    topic: str
    key: str
    event_type: str
    payload: dict[str, Any]
    headers: dict[str, str]
    created_at: datetime
    published_at: datetime | None = None
    attempts: int = 0
    last_error: str | None = None


IDEM_IN_PROGRESS = "IN_PROGRESS"
IDEM_COMPLETED = "COMPLETED"


@dataclass
class IdempotencyRecord:
    scope: str
    key: str
    method: str
    path: str
    request_hash: str
    status: str
    lock_token: str
    locked_at: datetime
    created_at: datetime
    expires_at: datetime
    response_status: int | None = None
    response_body: str | None = None
    content_type: str | None = None


@dataclass
class Reconciliation:
    id: str
    file_sha256: str
    created_at: datetime
    report: dict[str, Any]
    actor_id: str | None = None  # who uploaded the file
    actor_name: str | None = None
