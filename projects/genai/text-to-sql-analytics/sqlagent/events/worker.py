# Author: Animesh Kumar Dubey

"""Kafka consumers.

Audit worker (group ``sql-audit``, topic ``sql.query.executed``): decode + validate ->
insert into ``query_log`` (idempotent on event_id) -> commit the offset.

Feedback worker (group ``sql-feedback``, topic ``sql.feedback.submitted``): decode +
validate -> check the proposed SQL (the corrected query, or the answered query on a thumbs
up) with the SQL guard -> insert the feedback row and, when there is SQL, an example
candidate in the same transaction (``pending`` when the guard accepts it, ``rejected``
otherwise) -> commit. Nothing reaches the retrieval index until a reviewer approves the
candidate (``python -m sqlagent review``).

The offset is committed only after the database write, so a crash replays the record;
replays change nothing because both tables are keyed by the event id. A record that fails
schema validation, or whose key does not match its user, goes straight to the topic's
dead-letter topic; any other error is retried with exponential backoff up to
KAFKA_MAX_ATTEMPTS and then dead-lettered. Dead-letter records keep the original key,
value and headers and add ``dlt-*`` headers describing the failure.
"""

from __future__ import annotations

import logging
import signal
import socket
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from ..config import Settings
from ..guard import SqlGuard
from ..store.base import AppStore, FeedbackResult, QueryLogEntry
from .publisher import EventPublisher
from .schemas import SchemaError, decode

logger = logging.getLogger(__name__)


class PermanentError(Exception):
    """An error that retrying cannot fix: dead-letter at once."""


def backoff_ms(attempt: int, base_ms: int, max_ms: int) -> int:
    return min(max_ms, base_ms * (2 ** max(0, attempt - 1)))


def dlt_headers(msg: Any, error: BaseException, attempts: int, worker: str) -> list[tuple[str, bytes]]:
    original = [(k, v) for k, v in (msg.headers() or []) if not k.startswith("dlt-")]
    return [
        *original,
        ("dlt-original-topic", msg.topic().encode()),
        ("dlt-original-partition", str(msg.partition()).encode()),
        ("dlt-original-offset", str(msg.offset()).encode()),
        ("dlt-error-class", type(error).__name__.encode()),
        ("dlt-error-message", str(error)[:1000].encode("utf-8", "replace")),
        ("dlt-attempts", str(attempts).encode()),
        ("dlt-worker", worker.encode()),
        ("dlt-failed-at", datetime.now(UTC).isoformat(timespec="milliseconds").encode()),
    ]


@dataclass
class WorkerStats:
    processed: int = 0
    duplicates: int = 0
    retried: int = 0
    dead_lettered: int = 0
    committed: int = 0


def apply_query_event(store: AppStore, event: dict[str, Any]) -> bool:
    """Write one sql.query.executed event to the query log; False for a replay."""
    return store.record_query(QueryLogEntry.from_event(event))


def apply_feedback_event(store: AppStore, guard: SqlGuard, event: dict[str, Any]) -> FeedbackResult:
    """Record feedback; SQL it proposes becomes a candidate example if the guard accepts it."""
    sql = event.get("corrected_sql") or (event.get("sql") if event["rating"] == "up" else None)
    if sql:
        result = guard.check(sql)
        validation = "guard: allowed" if result.allowed else f"guard: {result.error_message()}"[:1000]
        return store.record_feedback(event, validation, result.allowed)
    return store.record_feedback(event, "", False)


@dataclass
class EventWorker:
    """Shared consume -> process -> commit loop with retries and dead-lettering."""

    consumer: Any
    publisher: EventPublisher
    settings: Settings
    event_type: str
    topic: str
    dlt_topic: str
    process: Callable[[dict[str, Any]], bool]
    sleep: Callable[[float], None] = time.sleep
    stats: WorkerStats = field(default_factory=WorkerStats)
    name: str = field(default_factory=lambda: f"worker@{socket.gethostname()}")
    _stop: bool = False

    def start(self) -> None:
        self.consumer.subscribe([self.topic])

    def handle(self, msg: Any) -> str:
        """Process one record and commit it. Returns "ok", "duplicate" or "dlt"."""
        attempts = 0
        error: BaseException | None = None
        written = True
        try:
            payload = decode(self.event_type, msg.value(), msg.headers())
        except SchemaError as exc:
            error, attempts = exc, 1
        else:
            key = (msg.key() or b"").decode("utf-8", "replace")
            if key and key != payload["user_id"]:
                error, attempts = SchemaError(f"key {key!r} does not match user_id {payload['user_id']!r}"), 1
            while error is None and attempts < self.settings.kafka_max_attempts:
                attempts += 1
                try:
                    written = self.process(payload)
                    break
                except PermanentError as exc:
                    error = exc
                except Exception as exc:  # transient until proven otherwise
                    logger.warning("attempt %d for %s failed: %s", attempts, payload.get("event_id"), exc)
                    if attempts >= self.settings.kafka_max_attempts:
                        error = exc
                    else:
                        self.stats.retried += 1
                        self.sleep(
                            backoff_ms(attempts, self.settings.kafka_backoff_ms, self.settings.kafka_backoff_max_ms)
                            / 1000
                        )
        if error is not None:
            self._dead_letter(msg, error, attempts)
            outcome = "dlt"
        elif written:
            self.stats.processed += 1
            outcome = "ok"
        else:
            self.stats.duplicates += 1
            outcome = "duplicate"
        self.consumer.commit(message=msg, asynchronous=False)
        self.stats.committed += 1
        return outcome

    def _dead_letter(self, msg: Any, error: BaseException, attempts: int) -> None:
        self.publisher.publish(
            self.dlt_topic,
            (msg.key() or b"").decode("utf-8", "replace"),
            "",
            {},
            headers=dlt_headers(msg, error, attempts, self.name),
            raw_value=msg.value() or b"",
        )
        self.stats.dead_lettered += 1
        logger.error(
            "dead-lettered %s[%d]@%d after %d attempt(s): %s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
            attempts,
            error,
        )

    def poll_once(self, timeout: float = 1.0) -> str | None:
        msg = self.consumer.poll(timeout)
        if msg is None:
            return None
        if msg.error():
            logger.warning("consumer error: %s", msg.error())
            return None
        return self.handle(msg)

    def run(self, max_idle_s: float | None = None) -> WorkerStats:
        """Consume until SIGTERM/SIGINT (or until idle for max_idle_s, for tests and smoke runs)."""

        def stop(*_: Any) -> None:
            self._stop = True

        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                signal.signal(sig, stop)
            except ValueError:  # not the main thread
                pass
        self.start()
        idle_since = time.monotonic()
        try:
            while not self._stop:
                if self.poll_once(1.0) is not None:
                    idle_since = time.monotonic()
                elif max_idle_s is not None and time.monotonic() - idle_since > max_idle_s:
                    break
        finally:
            self.consumer.close()
            self.publisher.flush()
        return self.stats


def audit_worker(
    consumer: Any, publisher: EventPublisher, settings: Settings, store: AppStore, **kw: Any
) -> EventWorker:
    return EventWorker(
        consumer,
        publisher,
        settings,
        "sql.query.executed",
        settings.topic_query_executed,
        settings.topic_query_executed_dlt,
        lambda event: apply_query_event(store, event),
        name=f"audit@{socket.gethostname()}",
        **kw,
    )


def feedback_worker(
    consumer: Any, publisher: EventPublisher, settings: Settings, store: AppStore, guard: SqlGuard, **kw: Any
) -> EventWorker:
    return EventWorker(
        consumer,
        publisher,
        settings,
        "sql.feedback.submitted",
        settings.topic_feedback,
        settings.topic_feedback_dlt,
        lambda event: apply_feedback_event(store, guard, event).written,
        name=f"feedback@{socket.gethostname()}",
        **kw,
    )
