# Author: Animesh Kumar Dubey

"""Kafka consumers.

Extraction worker (group ``kg-extract``, topic ``kg.document.ingested``):
    decode + validate -> index the stored document (chunks, extraction, graph rebuild)
    -> publish ``kg.graph.updated`` -> commit the offset.
The offset is committed only after the database write and the downstream publish, so a
crash at any point replays the record; replays are harmless because indexing is keyed
by content hash (an already indexed document is skipped).

Failures: a record that fails schema validation, or names a document that is not stored,
goes straight to the dead-letter topic. Any other error is retried with exponential
backoff up to KAFKA_MAX_ATTEMPTS, then dead-lettered. Dead-letter records keep the
original key, value and headers and add ``dlt-*`` headers describing the failure.

Community worker (group ``kg-communities``, topic ``kg.graph.updated``): a burst of
graph updates triggers one community re-detection. It waits until no update has arrived
for COMMUNITY_DEBOUNCE_S (or COMMUNITY_MAX_WAIT_S since the first pending one), skips
the work when communities are already at the current graph revision, and commits the
pending offsets after the communities are stored.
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
from ..indexer import Indexer
from ..store.base import GraphStore
from .publisher import EventPublisher
from .schemas import SchemaError, decode, new_event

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
    retried: int = 0
    dead_lettered: int = 0
    skipped: int = 0
    community_runs: int = 0
    committed: int = 0


@dataclass
class ExtractWorker:
    consumer: Any
    publisher: EventPublisher
    indexer: Indexer
    settings: Settings
    sleep: Callable[[float], None] = time.sleep
    stats: WorkerStats = field(default_factory=WorkerStats)
    name: str = field(default_factory=lambda: f"extract@{socket.gethostname()}")

    def start(self) -> None:
        self.consumer.subscribe([self.settings.topic_ingested])

    def handle(self, msg: Any) -> str:
        """Process one record and commit it. Returns "ok" or "dlt"."""
        attempts = 0
        error: BaseException | None = None
        try:
            payload = decode("kg.document.ingested", msg.value(), msg.headers())
        except SchemaError as exc:
            error, attempts = exc, 1
        else:
            key = (msg.key() or b"").decode("utf-8", "replace")
            if key and key != payload["doc_id"]:
                error, attempts = SchemaError(f"key {key!r} does not match doc_id {payload['doc_id']!r}"), 1
            while error is None and attempts < self.settings.kafka_max_attempts:
                attempts += 1
                try:
                    self._process(payload, msg)
                    break
                except (LookupError, PermanentError) as exc:
                    error = exc
                except Exception as exc:  # transient until proven otherwise
                    logger.warning("attempt %d for %s failed: %s", attempts, payload["doc_id"], exc)
                    if attempts >= self.settings.kafka_max_attempts:
                        error = exc
                    else:
                        self.stats.retried += 1
                        self.sleep(
                            backoff_ms(attempts, self.settings.kafka_backoff_ms, self.settings.kafka_backoff_max_ms)
                            / 1000
                        )
        outcome = "ok"
        if error is not None:
            self._dead_letter(msg, error, attempts, self.settings.topic_ingested_dlt)
            outcome = "dlt"
        else:
            self.stats.processed += 1
        self.consumer.commit(message=msg, asynchronous=False)
        self.stats.committed += 1
        return outcome

    def _process(self, payload: dict[str, Any], msg: Any) -> None:
        doc_id = payload["doc_id"]
        run = self.indexer.index_document(doc_id)  # database write happens here
        correlation = dict((k, v.decode()) for k, v in (msg.headers() or []) if v is not None).get("correlation-id")
        event = new_event(
            "kg.graph.updated",
            graph_revision=run.graph_revision,
            doc_id=doc_id,
            chunks_extracted=run.chunks_extracted,
            entities=len(self.indexer.store.entities()),
            relations=len(self.indexer.store.relations()),
        )
        self.publisher.publish(
            self.settings.topic_graph_updated, "graph", "kg.graph.updated", event, correlation_id=correlation
        )
        logger.info("indexed %s -> graph revision %d", doc_id, run.graph_revision)

    def _dead_letter(self, msg: Any, error: BaseException, attempts: int, topic: str) -> None:
        self.publisher.publish(
            topic,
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


@dataclass
class CommunityWorker:
    consumer: Any
    publisher: EventPublisher
    indexer: Indexer
    settings: Settings
    clock: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep
    stats: WorkerStats = field(default_factory=WorkerStats)
    name: str = field(default_factory=lambda: f"communities@{socket.gethostname()}")
    pending: dict[tuple[str, int], Any] = field(default_factory=dict)
    first_pending_at: float | None = None
    last_event_at: float | None = None

    def start(self) -> None:
        self.consumer.subscribe([self.settings.topic_graph_updated])

    @property
    def store(self) -> GraphStore:
        return self.indexer.store

    def observe(self, msg: Any) -> None:
        """Note a graph update; a malformed one is dead-lettered and committed at once."""
        try:
            decode("kg.graph.updated", msg.value(), msg.headers())
        except SchemaError as exc:
            self.publisher.publish(
                self.settings.topic_graph_updated_dlt,
                (msg.key() or b"").decode("utf-8", "replace"),
                "",
                {},
                headers=dlt_headers(msg, exc, 1, self.name),
                raw_value=msg.value() or b"",
            )
            self.stats.dead_lettered += 1
            self.consumer.commit(message=msg, asynchronous=False)
            self.stats.committed += 1
            return
        now = self.clock()
        self.pending[(msg.topic(), msg.partition())] = msg
        self.first_pending_at = self.first_pending_at if self.first_pending_at is not None else now
        self.last_event_at = now

    def due(self) -> bool:
        if not self.pending or self.last_event_at is None or self.first_pending_at is None:
            return False
        now = self.clock()
        return (
            now - self.last_event_at >= self.settings.community_debounce_s
            or now - self.first_pending_at >= self.settings.community_max_wait_s
        )

    def flush(self) -> str:
        """Re-detect communities if the graph moved on, then commit the pending offsets."""
        if not self.pending:
            return "idle"
        outcome = "skipped"
        error: BaseException | None = None
        for attempt in range(1, self.settings.kafka_max_attempts + 1):
            try:
                if self.store.community_revision() >= self.store.graph_revision():
                    self.stats.skipped += 1
                else:
                    self.indexer.rebuild_communities()
                    self.stats.community_runs += 1
                    outcome = "rebuilt"
                error = None
                break
            except Exception as exc:
                error = exc
                logger.warning("community re-detection attempt %d failed: %s", attempt, exc)
                if attempt < self.settings.kafka_max_attempts:
                    self.stats.retried += 1
                    self.sleep(
                        backoff_ms(attempt, self.settings.kafka_backoff_ms, self.settings.kafka_backoff_max_ms) / 1000
                    )
        if error is not None:
            for msg in self.pending.values():
                self.publisher.publish(
                    self.settings.topic_graph_updated_dlt,
                    (msg.key() or b"").decode("utf-8", "replace"),
                    "",
                    {},
                    headers=dlt_headers(msg, error, self.settings.kafka_max_attempts, self.name),
                    raw_value=msg.value() or b"",
                )
                self.stats.dead_lettered += 1
            outcome = "dlt"
        for msg in self.pending.values():
            self.consumer.commit(message=msg, asynchronous=False)
            self.stats.committed += 1
        self.pending.clear()
        self.first_pending_at = self.last_event_at = None
        return outcome


def run_loop(
    worker: ExtractWorker | CommunityWorker,
    *,
    max_messages: int | None = None,
    idle_timeout_s: float | None = None,
    poll_timeout_s: float = 0.5,
    should_stop: Callable[[], bool] = lambda: False,
    clock: Callable[[], float] = time.monotonic,
) -> int:
    """Poll until stopped, ``max_messages`` records were handled, or nothing arrived for
    ``idle_timeout_s``. Returns the number of records handled."""
    worker.start()
    handled = 0
    last_activity = clock()
    try:
        while not should_stop():
            msg = worker.consumer.poll(poll_timeout_s)
            if msg is not None and msg.error() is not None:
                logger.warning("consumer error: %s", msg.error())
                msg = None
            if msg is not None:
                last_activity = clock()
                handled += 1
                if isinstance(worker, ExtractWorker):
                    worker.handle(msg)
                else:
                    worker.observe(msg)
            if isinstance(worker, CommunityWorker) and worker.due():
                worker.flush()
            if max_messages is not None and handled >= max_messages:
                break
            if idle_timeout_s is not None and msg is None and clock() - last_activity >= idle_timeout_s:
                break
        if isinstance(worker, CommunityWorker):
            worker.flush()  # do not leave updates uncommitted on a clean stop
    finally:
        worker.publisher.flush()
        worker.consumer.close()
    return handled


def run_worker(
    settings: Settings, role: str, *, max_messages: int | None = None, idle_timeout_s: float | None = None
) -> int:
    """Entry point for ``python -m graphrag_kb worker``."""
    from ..runtime import build_runtime
    from .kafka import ensure_topics, make_consumer, make_producer

    if not settings.kafka_bootstrap_servers:
        logger.error("KAFKA_BOOTSTRAP_SERVERS is not set")
        return 2
    if not settings.database_url:
        logger.error("the workers need DATABASE_URL: the API and the workers must share one store")
        return 2
    if settings.kafka_create_topics:
        ensure_topics(settings, replication=settings.kafka_replication_factor)
    runtime = build_runtime(settings)
    stopping = {"flag": False}

    def stop(signum: int, _frame: Any) -> None:
        logger.info("signal %d: finishing the current record and stopping", signum)
        stopping["flag"] = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    publisher = EventPublisher(make_producer(settings, role), role, settings.kafka_publish_timeout_s)
    worker: ExtractWorker | CommunityWorker
    if role == "extract":
        worker = ExtractWorker(
            make_consumer(settings, settings.extract_group, role), publisher, runtime.indexer, settings
        )
    elif role == "communities":
        worker = CommunityWorker(
            make_consumer(settings, settings.community_group, role), publisher, runtime.indexer, settings
        )
    else:
        logger.error("unknown worker role %r", role)
        return 2
    try:
        handled = run_loop(
            worker, max_messages=max_messages, idle_timeout_s=idle_timeout_s, should_stop=lambda: stopping["flag"]
        )
    finally:
        runtime.close()
    logger.info("worker %s stopped after %d record(s): %s", role, handled, worker.stats)
    return 0
