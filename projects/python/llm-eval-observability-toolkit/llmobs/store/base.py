# Records and the store interface shared by the in-memory store (default) and the Postgres store
# (system of record when DATABASE_URL is set). Every write is idempotent: spans by span_id,
# evaluator results by (span_id, evaluator), alert events by (alert_id, state), offline runs by
# run_id, so a redelivered message or a retried request changes nothing. An alert transition is a
# compare and set on the stored state, so two engine replicas cannot both make it.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

from collections.abc import Callable, Iterable
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Any, Protocol

import psycopg

# Spans of offline runs sent to a collector. They carry the live route names, so window queries leave
# this app out unless the caller selects it.
OFFLINE_APP = "offline-eval"


def store_unavailable(exc: BaseException) -> bool:
    """True when the database could not be reached or had to give up, so the same call can work
    later; False for a record it can never accept (a bad value, a row over an index limit)."""
    if isinstance(exc, psycopg.errors.ReadOnlySqlTransaction):  # a standby answers during a failover
        return True
    if not isinstance(exc, psycopg.OperationalError):
        return False
    return not (exc.sqlstate or "").startswith("54")  # program limit exceeded: never gets better


@dataclass
class SpanRow:
    span_id: str
    trace_id: str
    parent_span_id: str | None
    name: str
    kind: str
    start_ns: int
    end_ns: int
    duration_ms: float
    status: str
    status_message: str | None
    app: str | None
    route: str | None
    model: str | None
    input_tokens: int | None
    output_tokens: int | None
    cost_usd: Decimal | None
    attributes: dict[str, Any]
    received_at: datetime


@dataclass(frozen=True)
class LlmPoint:
    """The narrow projection of an llm span that metrics and alerts aggregate."""

    end_ns: int
    duration_ms: float
    status: str
    app: str | None
    route: str | None
    model: str | None
    input_tokens: int | None
    output_tokens: int | None
    cost_usd: Decimal | None


@dataclass
class EvalRow:
    span_id: str
    trace_id: str
    evaluator: str
    passed: bool
    score: float | None
    reason: str
    app: str | None
    route: str | None
    model: str | None
    span_end_ns: int
    evaluated_at: datetime


@dataclass(frozen=True)
class EvalPoint:
    """The narrow projection of an evaluator result that metrics and alerts aggregate."""

    evaluator: str
    passed: bool
    app: str | None
    route: str | None
    model: str | None


@dataclass
class AlertRow:
    alert_id: str
    rule: str
    type: str
    fingerprint: str
    severity: str
    state: str  # pending | firing | resolved
    value: float | None
    threshold: float
    labels: dict[str, str]
    started_at: datetime
    fired_at: datetime | None
    resolved_at: datetime | None
    last_evaluated_at: datetime
    summary: str


@dataclass
class OutboxEvent:
    topic: str  # logical name: "spans.v1" or "alerts.v1"; the relay adds the prefix
    key: str
    payload: dict[str, Any]
    headers: dict[str, str] = field(default_factory=dict)
    id: int | None = None


@dataclass(frozen=True)
class TraceFilter:
    route: str | None = None
    app: str | None = None
    model: str | None = None
    status: str | None = None  # OK | ERROR
    min_latency_ms: float | None = None
    limit: int = 50


class Store(Protocol):
    kind: str

    def ping(self) -> bool: ...

    def insert_spans(self, rows: list[SpanRow], events_for: Callable[[SpanRow], list[OutboxEvent]]) -> set[str]:
        """Insert rows not yet stored (by span_id) and, in the same transaction, their outbox
        events. Returns the span ids that were new."""

    def get_trace(self, trace_id: str) -> list[SpanRow]: ...

    def find_traces(self, f: TraceFilter) -> list[list[SpanRow]]:
        """Traces matching the filter, newest first by trace start, each as its spans."""

    def llm_points(
        self, start_ns: int, end_ns: int, app: str | None = None, route: str | None = None, model: str | None = None
    ) -> list[LlmPoint]:
        """llm spans with start_ns < end_time <= end_ns (offline runs only when app selects them)."""

    def cost_sum(
        self, start_ns: int, end_ns: int, app: str | None = None, route: str | None = None, model: str | None = None
    ) -> Decimal:
        """Cost of the priced spans among llm_points of the same arguments, added up by the store."""

    def latest_end_ns(self, not_after_ns: int) -> int | None:
        """End time of the newest live span that ended at or before not_after_ns."""

    def insert_evals(self, rows: Iterable[EvalRow]) -> list[EvalRow]:
        """Insert the results not yet stored; returns the ones that were new."""

    def evals(
        self,
        start_ns: int,
        end_ns: int,
        evaluator: str | None = None,
        app: str | None = None,
        route: str | None = None,
        model: str | None = None,
    ) -> list[EvalPoint]:
        """Results of spans with start_ns < end_time <= end_ns (offline runs only when app selects them)."""

    def evals_for_trace(self, trace_id: str) -> list[EvalRow]: ...

    def open_alert(self, rule: str) -> AlertRow | None:
        """The rule's pending or firing alert, if any."""

    def transition_alert(self, row: AlertRow, expected: str | None, events: list[OutboxEvent]) -> bool:
        """Store the alert in its new state and, in the same transaction, its published transition,
        only if the stored state is still `expected` (None: the rule has no open alert). False when
        another engine was first; then nothing changed."""

    def touch_alert(self, alert_id: str, state: str, value: float | None, at: datetime) -> None:
        """Update the running value of an alert that is still in that state."""

    def delete_alert(self, alert_id: str) -> bool:
        """Remove an alert that is still pending; False when it is not."""

    def firing_rules(self) -> set[str]: ...

    def list_alerts(self, state: str | None = None, rule: str | None = None) -> list[AlertRow]: ...

    def relay_lock(self) -> AbstractContextManager[bool]:
        """Held for one relay round; yields False when another relay process holds it."""

    def outbox_batch(self, limit: int = 200) -> list[OutboxEvent]: ...

    def outbox_mark_published(self, ids: list[int]) -> None: ...

    def outbox_mark_failed(self, reasons: dict[int, str]) -> None:
        """Take events out of the queue that can never be published, keeping the reason."""

    def outbox_pending(self) -> int: ...

    def outbox_cleanup(self, older_than_days: float) -> int:
        """Delete events that left the queue more than that many days ago."""

    def save_run(self, report: dict[str, Any]) -> None: ...

    def list_runs(self) -> list[dict[str, Any]]: ...

    def get_run(self, run_id: str) -> dict[str, Any] | None: ...

    def close(self) -> None: ...
