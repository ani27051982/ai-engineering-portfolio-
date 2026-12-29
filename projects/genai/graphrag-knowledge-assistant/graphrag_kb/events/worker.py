# Author: Animesh Kumar Dubey

"""Kafka consumers.

Extraction worker (group ``kg-extract``, topic ``kg.document.ingested``):
    decode + validate -> index the stored document (chunks, extraction, graph rebuild)
    -> publish ``kg.graph.updated`` -> commit the offset.
The offset is committed only after the database write and the downstream publish, so a
crash at any point replays the record; replays are harmless because indexing is keyed
by content hash (an already indexed document is skipped).

Failures: a record that fails schema validation, or names a document that is not stored,
goes straight to the dead-letter topic. Any other error of the record is retried with exponential
backoff up to KAFKA_MAX_ATTEMPTS, then dead-lettered. Dead-letter records keep the
original key, value and headers and add ``dlt-*`` headers describing the failure.
An outage is not a failure of the record: while the database or the broker is away, or the
model provider (for up to KAFKA_MODEL_OUTAGE_MAX_S), the worker waits with the capped backoff
and tries the same record again.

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

import psycopg
from confluent_kafka import KafkaException, TopicPartition

from ..config import Settings
from ..indexer import Indexer
from ..outage import is_model_outage, is_store_outage
from ..store.base import GraphStore
from .publisher import EventPublisher, PublishError, RecordTooLarge
from .schemas import SchemaError, decode, header_map, new_event

logger = logging.getLogger(__name__)


class PermanentError(Exception):
    """An error that retrying cannot fix: dead-letter at once."""


def backoff_ms(attempt: int, base_ms: int, max_ms: int) -> int:
    return min(max_ms, base_ms * (2 ** min(30, max(0, attempt - 1))))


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
    outage_waits: int = 0
    skipped: int = 0
    community_runs: int = 0
    committed: int = 0


class _Stopped(Exception):
    """The worker was asked to stop while it waited for an outage to end."""


@dataclass
class _Worker:
    """What both workers share: waiting, publishing to the dead-letter topic, committing."""

    consumer: Any
    publisher: EventPublisher
    indexer: Indexer
    settings: Settings
    sleep: Callable[[float], None] = time.sleep
    clock: Callable[[], float] = time.monotonic
    stats: WorkerStats = field(default_factory=WorkerStats)
    name: str = ""
    should_stop: Callable[[], bool] = lambda: False
    paused: set[tuple[str, int]] = field(default_factory=set)  # paused by a wait and not yet resumed

    def attempt(self, work: Callable[[], Any], what: str) -> tuple[BaseException | None, int]:
        """Run ``work`` until it succeeds, fails for good or used up KAFKA_MAX_ATTEMPTS; returns
        (error, attempts). An outage uses up no attempt: the record is good and the next one
        would fail as well, so the worker waits. A store or broker outage may last for ever; a
        model outage ends after KAFKA_MODEL_OUTAGE_MAX_S, because a provider that always fails
        on this one document looks the same."""
        attempts = waits = 0
        first_model_outage: float | None = None
        while True:
            try:
                work()
                return None, attempts + 1
            except (LookupError, PermanentError) as exc:
                return exc, attempts + 1
            except Exception as exc:
                outage = is_store_outage(exc) or isinstance(exc, PublishError)
                if is_model_outage(exc):
                    now = self.clock()
                    first_model_outage = now if first_model_outage is None else first_model_outage
                    outage = now - first_model_outage < self.settings.kafka_model_outage_max_s
                if outage:
                    waits += 1
                    self.stats.outage_waits += 1
                    logger.warning("waiting for an outage to end (%s, wait %d): %s", what, waits, exc)
                    self.wait(self._backoff_s(waits))
                    continue
                attempts += 1
                logger.warning("attempt %d for %s failed: %s", attempts, what, exc)
                if attempts >= self.settings.kafka_max_attempts:
                    return exc, attempts
                self.stats.retried += 1
                self.wait(self._backoff_s(attempts))

    def _backoff_s(self, attempt: int) -> float:
        return backoff_ms(attempt, self.settings.kafka_backoff_ms, self.settings.kafka_backoff_max_ms) / 1000

    def wait(self, seconds: float) -> None:
        """Sleep in short steps. The consumer is polled meanwhile with every partition paused,
        so that the group does not take a waiting worker for a dead one."""
        remaining = seconds
        while remaining > 0:
            if self.should_stop():
                raise _Stopped
            step = min(remaining, 1.0)
            self.sleep(step)
            remaining -= step
            self._poll_paused()

    def _poll_paused(self) -> None:
        self._pause(self.consumer.assignment())
        msg = self.consumer.poll(0)
        if msg is not None and msg.error() is None:
            # from a partition assigned just now: hand it back, it is read again after resume
            position = TopicPartition(msg.topic(), msg.partition(), msg.offset())
            self._pause([position])
            self.consumer.seek(position)

    def _pause(self, partitions: list[TopicPartition]) -> None:
        self.consumer.pause(partitions)
        self.paused |= {(p.topic, p.partition) for p in partitions}

    def resume(self) -> None:
        """Resume what a wait paused. The client keeps a partition paused while another member of
        the group has it, so one that is away now is resumed when it comes back (``run_loop``)."""
        if not self.paused:
            return
        back = [p for p in self.consumer.assignment() if (p.topic, p.partition) in self.paused]
        if back:
            self.consumer.resume(back)
            self.paused -= {(p.topic, p.partition) for p in back}

    def dead_letter(self, msg: Any, error: BaseException, attempts: int, topic: str) -> None:
        key = (msg.key() or b"").decode("utf-8", "replace")
        value = msg.value() or b""
        headers = dlt_headers(msg, error, attempts, self.name)

        def send() -> None:
            try:
                self.publisher.publish(topic, key, "", {}, headers=headers, raw_value=value)
            except RecordTooLarge:
                # the extra headers can push a record over the broker's limit: keep the failure and
                # where the value is (dlt-original-topic, -partition and -offset)
                omitted = [*headers, ("dlt-value-omitted", f"{len(value)} bytes".encode())]
                try:
                    self.publisher.publish(topic, key, "", {}, headers=omitted, raw_value=b"")
                except RecordTooLarge:  # its own key or headers fill the limit: only the failure is left
                    omitted = [(k, v) for k, v in omitted if k.startswith("dlt-")]
                    self.publisher.publish(topic, "", "", {}, headers=omitted, raw_value=b"")

        failed, _ = self.attempt(send, f"dead letter to {topic}")
        if failed is not None:  # not committed, so the record is read again after a restart
            raise failed
        self.stats.dead_lettered += 1
        logger.error(
            "dead-lettered %s[%d]@%d after %d attempt(s): %s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
            attempts,
            error,
        )

    def commit(self, msg: Any) -> None:
        try:
            self.consumer.commit(message=msg, asynchronous=False)
            self.stats.committed += 1
        except KafkaException as exc:
            # the group gave the partition away during a long record, or the broker is away: the
            # record is read once more, and an indexed document is skipped then
            logger.warning(
                "could not commit %s[%d]@%d, it will be read again: %s", msg.topic(), msg.partition(), msg.offset(), exc
            )


@dataclass
class ExtractWorker(_Worker):
    name: str = field(default_factory=lambda: f"extract@{socket.gethostname()}")

    def start(self) -> None:
        self.consumer.subscribe([self.settings.topic_ingested])

    def handle(self, msg: Any) -> str:
        """Process one record and commit it. Returns "ok", "dlt", or "stopped" when the worker was
        stopped during an outage: the record is not committed then and is read again."""
        try:
            return self._handle(msg)
        except _Stopped:
            logger.info("stopped while waiting; %s[%d]@%d stays", msg.topic(), msg.partition(), msg.offset())
            return "stopped"
        finally:
            self.resume()

    def _handle(self, msg: Any) -> str:
        error: BaseException | None
        try:
            payload = decode("kg.document.ingested", msg.value(), msg.headers())
            key = (msg.key() or b"").decode("utf-8", "replace")
            if key and key != payload["doc_id"]:
                raise SchemaError(f"key {key!r} does not match doc_id {payload['doc_id']!r}")
        except SchemaError as exc:
            error, attempts = exc, 1
        else:
            error, attempts = self.attempt(lambda: self._process(payload, msg), payload["doc_id"])
        outcome = "ok"
        if error is not None:
            self.dead_letter(msg, error, attempts, self.settings.topic_ingested_dlt)
            outcome = "dlt"
        else:
            self.stats.processed += 1
        self.commit(msg)
        return outcome

    def _process(self, payload: dict[str, Any], msg: Any) -> None:
        doc_id = payload["doc_id"]
        run = self.indexer.index_document(doc_id)  # database write happens here
        correlation = header_map(msg.headers()).get("correlation-id")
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


@dataclass
class CommunityWorker(_Worker):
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
            try:
                self.dead_letter(msg, exc, 1, self.settings.topic_graph_updated_dlt)
                self.commit(msg)
            except _Stopped:
                logger.info("stopped while waiting; %s[%d]@%d stays", msg.topic(), msg.partition(), msg.offset())
            finally:
                self.resume()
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
        try:
            return self._flush()
        except _Stopped:
            logger.info("stopped while waiting; %d pending offset(s) stay uncommitted", len(self.pending))
            return "stopped"
        finally:
            self.resume()

    def _flush(self) -> str:
        outcomes = []

        def rebuild() -> None:
            if self.store.community_revision() >= self.store.graph_revision():
                self.stats.skipped += 1
                outcomes.append("skipped")
            else:
                self.indexer.rebuild_communities()
                self.stats.community_runs += 1
                outcomes.append("rebuilt")

        error, attempts = self.attempt(rebuild, "community re-detection")
        if error is not None:
            for msg in self.pending.values():
                self.dead_letter(msg, error, attempts, self.settings.topic_graph_updated_dlt)
            outcomes.append("dlt")
        for msg in self.pending.values():
            self.commit(msg)
        self.pending.clear()
        self.first_pending_at = self.last_event_at = None
        return outcomes[-1]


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
    worker.should_stop = should_stop
    worker.start()
    handled = 0
    last_activity = clock()
    try:
        while not should_stop():
            worker.resume()  # a partition that was paused by a wait and came back only now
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


def wait_for_schema(settings: Settings, should_stop: Callable[[], bool], sleep: Callable[[float], None]) -> bool:
    """Wait until the database answers and has this version's migrations (during a rolling update
    the workers can start before the API's migrate step). False when asked to stop."""
    from ..migrate import pending_migrations

    while not should_stop():
        try:
            pending = pending_migrations(settings.database_url or "", settings.db_schema)
        except psycopg.OperationalError as exc:
            logger.warning("waiting for the database: %s", exc)
        else:
            if not pending:
                return True
            names = ", ".join(f"{m.version:03d}_{m.name}" for m in pending)
            logger.warning("waiting for migrations %s (python -m graphrag_kb migrate)", names)
        sleep(2.0)
    return False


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
    if role not in {"extract", "communities"}:
        logger.error("unknown worker role %r", role)
        return 2
    stopping = {"flag": False}

    def stop(signum: int, _frame: Any) -> None:
        logger.info("signal %d: finishing the current record and stopping", signum)
        stopping["flag"] = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    if not wait_for_schema(settings, lambda: stopping["flag"], time.sleep):
        return 0
    if settings.kafka_create_topics:
        ensure_topics(settings, replication=settings.kafka_replication_factor)
    runtime = build_runtime(settings)
    publisher = EventPublisher(make_producer(settings, role), role, settings.kafka_publish_timeout_s)
    worker: ExtractWorker | CommunityWorker
    if role == "extract":
        worker = ExtractWorker(
            make_consumer(settings, settings.extract_group, role), publisher, runtime.indexer, settings
        )
    else:
        worker = CommunityWorker(
            make_consumer(settings, settings.community_group, role), publisher, runtime.indexer, settings
        )
    try:
        handled = run_loop(
            worker, max_messages=max_messages, idle_timeout_s=idle_timeout_s, should_stop=lambda: stopping["flag"]
        )
    finally:
        runtime.close()
    logger.info("worker %s stopped after %d record(s): %s", role, handled, worker.stats)
    return 0
