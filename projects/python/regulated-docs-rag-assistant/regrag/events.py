# Kafka events: answers.v1 (one per audited question, keyed by request id) and corpus.v1, the
# outbox relay that publishes them with an idempotent producer, and the per-document statistics
# consumer that commits only after its database write and sends poison records to a DLT.
#
# Author: Animesh Kumar Dubey

"""Event construction, validation, publishing and consumption.

Delivery chain: the audit row and its event are written in one transaction (outbox). The relay
reads unpublished outbox rows in id order, produces them with ``enable.idempotence=true`` and
``acks=all``, waits for the delivery reports and only then marks the rows published. A crash
between produce and mark means the row is produced again: at least once. The consumer makes that
harmless: ``apply_answer_event`` records the ``event_id`` in the same transaction as the stats
update, so a duplicate changes nothing. The consumer commits the offset after that write.
"""

from __future__ import annotations

import json
import logging
import time
from collections import deque
from collections.abc import Callable
from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from typing import Any

import jsonschema
from confluent_kafka import KafkaError, KafkaException

from .config import PROJECT_ROOT, KafkaSettings

log = logging.getLogger("regrag.events")

SCHEMA_FILES = {"answer.recorded": "answers.v1.json", "document.indexed": "corpus.v1.json"}


@lru_cache(maxsize=8)
def _validator(schema_dir: str, filename: str) -> jsonschema.Draft202012Validator:
    schema = json.loads((Path(schema_dir) / filename).read_text(encoding="utf-8"))
    return jsonschema.Draft202012Validator(schema)


def validate_event(payload: dict, schema_dir: Path | str = PROJECT_ROOT / "schemas") -> None:
    """Raise ``jsonschema.ValidationError`` when the payload does not match its schema."""
    filename = SCHEMA_FILES.get(payload.get("event_type", ""))
    if filename is None:
        raise jsonschema.ValidationError(f"unknown event_type {payload.get('event_type')!r}")
    _validator(str(schema_dir), filename).validate(payload)


def _now() -> str:
    return datetime.now(UTC).isoformat()


def answer_event(topic: str, audit: dict,
                 schema_dir: Path | str = PROJECT_ROOT / "schemas") -> tuple[str, str, dict, dict]:
    """(topic, key, payload, headers) for one audit record, checked against its schema. The event
    id is derived from the request id, so writing the same audit twice yields the same event id."""
    cited = audit.get("citations") or []
    retrieved = [r["chunk_id"] for r in audit.get("retrieved") or []]
    payload = {
        "event_id": f"answer:{audit['request_id']}",
        "event_type": "answer.recorded",
        "schema_version": 1,
        "occurred_at": audit.get("created_at") or _now(),
        "request_id": audit["request_id"],
        "refused": bool(audit["refused"]),
        "refusal_reason": audit.get("refusal_reason"),
        "mode": audit["mode"],
        "as_of": audit["as_of"],
        "top_doc_id": retrieved[0].split(":", 1)[0] if retrieved else None,
        "cited_doc_ids": sorted({c["doc_id"] for c in cited}),
        "cited_chunk_ids": list(dict.fromkeys(c["chunk_id"] for c in cited)),
        "retrieved_chunk_ids": retrieved,
        "latency_ms": float(audit.get("latency_ms") or 0.0),
        "generator": audit.get("generator") or "",
        "corpus_version": audit.get("corpus_version") or "",
        "question_sha256": audit["question_sha256"],
    }
    validate_event(payload, schema_dir)
    headers = {"event_type": "answer.recorded", "schema_version": "1", "request_id": audit["request_id"]}
    return topic, audit["request_id"], payload, headers


def corpus_event(topic: str, doc, action: str,
                 schema_dir: Path | str = PROJECT_ROOT / "schemas") -> tuple[str, str, dict, dict]:
    payload = {
        "event_id": f"doc:{doc.doc_id}:{doc.version}:{doc.sha256[:16]}:{action}",
        "event_type": "document.indexed",
        "schema_version": 1,
        "occurred_at": _now(),
        "action": action,
        "doc_id": doc.doc_id,
        "version": doc.version,
        "effective_date": doc.effective_date.isoformat(),
        "supersedes": doc.supersedes,
        "sha256": doc.sha256,
        "chunks": len(doc.chunks),
    }
    validate_event(payload, schema_dir)
    return topic, doc.doc_id, payload, {"event_type": "document.indexed", "schema_version": "1"}


# ---- clients ----------------------------------------------------------------------------


def producer_config(k: KafkaSettings) -> dict[str, Any]:
    return {
        "bootstrap.servers": k.bootstrap_servers,
        "client.id": f"{k.client_id}-relay",
        # idempotent producer: retries never duplicate or reorder within a partition
        "enable.idempotence": True,
        "acks": "all",
        "max.in.flight.requests.per.connection": 5,
        "linger.ms": 5,
        "compression.type": k.compression,
        # a record that was not acknowledged leaves the producer's queue: the outbox row is still
        # there and is produced again, so keeping both would send it twice
        "message.timeout.ms": max(int(k.publish_timeout_s * 1000), 1000),
        **k.security_config(),
    }


def consumer_config(k: KafkaSettings) -> dict[str, Any]:
    return {
        "bootstrap.servers": k.bootstrap_servers,
        "group.id": k.stats_group,
        "client.id": f"{k.client_id}-stats",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
        **k.security_config(),
    }


def missing_topics(k: KafkaSettings, admin=None) -> list[str]:
    from confluent_kafka.admin import AdminClient

    admin = admin or AdminClient({"bootstrap.servers": k.bootstrap_servers, **k.security_config()})
    existing = set(admin.list_topics(timeout=10).topics)
    return [t for t in k.topics if t not in existing]


def ensure_topics(k: KafkaSettings, admin=None) -> list[str]:
    """Create the topics if missing: the dead-letter topic with one partition and 28 days of
    retention, the others with ``partitions`` and 14 days. Returns the names created."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = admin or AdminClient({"bootstrap.servers": k.bootstrap_servers, **k.security_config()})
    day_ms = 24 * 3600 * 1000
    wanted = [NewTopic(t, num_partitions=1 if t == k.answers_dlt else k.partitions,
                       replication_factor=k.replication_factor,
                       config={"cleanup.policy": "delete",
                               "retention.ms": str((28 if t == k.answers_dlt else 14) * day_ms)})
              for t in missing_topics(k, admin)]
    created = []
    for topic, fut in admin.create_topics(wanted).items() if wanted else []:
        try:
            fut.result()
            created.append(topic)
        except Exception as exc:  # noqa: BLE001 - another process may have created it first
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise
    if created:
        log.info("kafka topics created", extra={"fields": {"topics": created}})
    return created


class Heartbeat:
    """Touches a file at most every ``every_s`` seconds from a poll loop; Kubernetes probes check
    its age, so a stuck loop (not just a dead process) gets restarted."""

    def __init__(self, path: str = "", every_s: float = 5.0) -> None:
        self.path, self.every_s = path, every_s
        self._last: float | None = None  # the first beat always writes, however young the clock is

    def beat(self) -> None:
        now = time.monotonic()
        if self.path and (self._last is None or now - self._last >= self.every_s):
            Path(self.path).touch()
            self._last = now


class PublishError(RuntimeError):
    pass


class RecordTooLargeError(PublishError):
    """The producer or the broker refuses a record of this size, however often it is sent."""


def _too_large(err) -> bool:
    return isinstance(err, KafkaError) and err.code() == KafkaError.MSG_SIZE_TOO_LARGE


def _deliver(producer, records: list[tuple[str, bytes | None, bytes | None, list[tuple[str, bytes]]]],
             timeout_s: float) -> None:
    """Produce all, flush, and check every delivery report: a record whose delivery failed also
    leaves the queue, so an empty queue alone does not mean that the broker has it."""
    errors: list = []

    def on_delivery(err, _msg) -> None:
        if err is not None:
            errors.append(err)

    try:
        for topic, key, value, headers in records:
            producer.produce(topic, key=key, value=value, headers=headers, on_delivery=on_delivery)
            producer.poll(0)
        # a little longer than message.timeout.ms, so an expired record is reported here
        remaining = producer.flush(timeout_s + 1)
    except (KafkaException, BufferError) as exc:
        kind = RecordTooLargeError if exc.args and _too_large(exc.args[0]) else PublishError
        raise kind(f"produce failed: {exc}") from exc
    if remaining:
        raise PublishError(f"{remaining} records not delivered within {timeout_s}s")
    if errors:
        kind = RecordTooLargeError if _too_large(errors[0]) else PublishError
        raise kind(f"delivery failed: {errors[0]}")


class KafkaPublisher:
    """Synchronous publish of a batch, see ``_deliver``."""

    def __init__(self, k: KafkaSettings, producer=None) -> None:
        if producer is None:
            from confluent_kafka import Producer

            producer = Producer(producer_config(k))
        self.producer = producer
        self.timeout = k.publish_timeout_s

    def publish(self, records: list[tuple[str, str, dict, dict]]) -> None:
        _deliver(self.producer, [(topic, key.encode(), json.dumps(payload).encode(),
                                  [(k, v.encode()) for k, v in headers.items()])
                                 for topic, key, payload, headers in records], self.timeout)

    def close(self) -> None:
        self.producer.flush(self.timeout)


class OutboxRelay:
    """Moves outbox rows to Kafka. Rows are marked published only after the broker acked them."""

    def __init__(self, store, publisher: KafkaPublisher, batch: int = 100) -> None:
        self.store, self.publisher, self.batch = store, publisher, batch
        self.published = 0

    def run_once(self) -> int:
        rows = self.store.fetch_outbox(self.batch)
        if not rows:
            return 0
        self.publisher.publish([(r.topic, r.key, r.payload, r.headers) for r in rows])
        self.store.mark_published([r.id for r in rows])
        self.published += len(rows)
        log.info("outbox relayed", extra={"fields": {"events": len(rows), "last_id": rows[-1].id}})
        return len(rows)

    def run(self, poll_interval_s: float = 1.0, stop: Callable[[], bool] = lambda: False,
            heartbeat: Heartbeat | None = None) -> None:
        heartbeat = heartbeat or Heartbeat()
        while not stop():
            heartbeat.beat()
            try:
                n = self.run_once()
            except PublishError as exc:
                log.error("outbox relay failed, will retry", extra={"fields": {"error": str(exc)}})
                n = 0
            except Exception as exc:  # noqa: BLE001 - only an unreachable database is waited out
                if not is_outage(exc):
                    raise
                log.error("outbox relay cannot reach the database, will retry",
                          extra={"fields": {"error": type(exc).__name__}})
                n = 0
            if n == 0:
                time.sleep(poll_interval_s)


def backoff_ms(attempt: int, base_ms: int, max_ms: int) -> int:
    """Exponential backoff: base, 2*base, 4*base, ... capped at max."""
    return min(max_ms, base_ms * (2 ** max(attempt - 1, 0)))


# SQLSTATE classes that say something about the database and nothing about the record: connection
# (08), rollback (40), access rule or missing table (42), resources (53), not in the right state
# (55), shutdown or cancel (57), system error (58)
_OUTAGE_CLASSES = ("08", "40", "42", "53", "55", "57", "58")


def is_outage(exc: BaseException) -> bool:
    """True when the store could not be used at all, False when it refused this record."""
    import psycopg

    if isinstance(exc, psycopg.Error):
        state = exc.sqlstate
        if state is None:  # no answer from a server: connection lost, pool timeout
            return isinstance(exc, psycopg.OperationalError | psycopg.InterfaceError)
        return state[:2] in _OUTAGE_CLASSES or state == "25006"  # read only: a failover is under way
    return isinstance(exc, ConnectionError | TimeoutError)


class StatsConsumer:
    """Aggregates answers.v1 into per-document statistics.

    For each record: decode and validate (a poison record goes to the DLT at once), apply it to
    the store (idempotent on event_id), and commit the offset only after the record was handled.
    A write the store refuses is retried with backoff up to ``max_attempts`` and then sent to the
    DLT. A database that cannot be reached is waited out: capped backoff, no attempt used up, the
    partitions paused but still polled so that the group keeps this member, and a stop request
    ends the wait without a commit."""

    def __init__(self, k: KafkaSettings, store, consumer=None, dlt_producer=None,
                 sleep: Callable[[float], None] = time.sleep,
                 schema_dir: Path | str = PROJECT_ROOT / "schemas") -> None:
        self.k, self.store, self.sleep, self.schema_dir = k, store, sleep, schema_dir
        if consumer is None:
            from confluent_kafka import Consumer

            consumer = Consumer(consumer_config(k))
        if dlt_producer is None:
            from confluent_kafka import Producer

            dlt_producer = Producer(producer_config(k))
        self.consumer, self.dlt = consumer, dlt_producer
        self._backlog: deque = deque()  # records handed out while a database outage was waited out
        self._waited = False  # the partitions are paused
        self.stats = {"consumed": 0, "applied": 0, "duplicates": 0, "dead_lettered": 0, "retries": 0}

    def _dead_letter(self, msg, reason: str, attempts: int) -> None:
        # the reason may quote the record, half surrogate pairs included
        notes = [
            ("dlt.reason", reason[:500].encode("utf-8", "replace")), ("dlt.attempts", str(attempts).encode()),
            ("dlt.source", f"{msg.topic()}/{msg.partition()}/{msg.offset()}".encode())]
        timeout = self.k.publish_timeout_s
        try:
            try:
                _deliver(self.dlt, [(self.k.answers_dlt, msg.key(), msg.value(), list(msg.headers() or []) + notes)],
                         timeout)
            except RecordTooLargeError:
                # retrying would block the partition for ever: send the notes alone; dlt.source says
                # where the whole record is as long as the topic keeps it
                notes.append(("dlt.truncated", b"key, value and headers left out: too large"))
                _deliver(self.dlt, [(self.k.answers_dlt, None, None, notes)], timeout)
        except PublishError as exc:
            # the caller must not commit: the record would be lost without a trace
            raise PublishError(f"dead-letter record not delivered: {exc}") from exc
        self.stats["dead_lettered"] += 1
        log.error("record sent to the dead-letter topic", extra={"fields": {
            "reason": reason[:200], "attempts": attempts, "offset": msg.offset(), "partition": msg.partition()}})

    def _wait(self, seconds: float) -> None:
        """Back off during an outage without leaving the group: a paused partition returns no
        records, but polling it keeps the membership alive and lets a rebalance happen."""
        while seconds > 0:
            self.consumer.pause(self.consumer.assignment())
            msg = self.consumer.poll(0)
            if msg is not None and not msg.error():
                self._backlog.append(msg)  # from a partition assigned a moment ago
            step = min(seconds, 0.5)
            self.sleep(step)
            seconds -= step

    def handle(self, msg, stop: Callable[[], bool] = lambda: False, heartbeat: Heartbeat | None = None) -> str:
        """Process one record; returns applied, duplicate, dead_lettered, or stopped (not handled,
        do not commit). Never raises for a bad record, so the partition keeps moving."""
        heartbeat = heartbeat or Heartbeat()
        self.stats["consumed"] += 1
        try:
            payload = json.loads(msg.value())
            if not isinstance(payload, dict) or payload.get("event_type") != "answer.recorded":
                raise ValueError("not an answer.recorded event")
            validate_event(payload, self.schema_dir)
        except Exception as exc:  # noqa: BLE001 - whatever decoding raises, the record is the reason
            self._dead_letter(msg, f"invalid: {type(exc).__name__}: {str(exc)[:200]}", 0)
            return "dead_lettered"
        try:
            return self._apply(msg, payload, stop, heartbeat)
        finally:
            if self._waited:
                self.consumer.resume(self.consumer.assignment())
                self._waited = False

    def _apply(self, msg, payload: dict, stop: Callable[[], bool], heartbeat: Heartbeat) -> str:
        attempt = 0
        outages = 0
        while True:
            attempt += 1
            try:
                applied = self.store.apply_answer_event(payload["event_id"], payload)
                break
            except Exception as exc:  # noqa: BLE001 - refused writes are retried, then dead-lettered
                if is_outage(exc):
                    attempt -= 1
                    outages += 1
                    wait = backoff_ms(min(outages, 20), self.k.retry_backoff_ms, self.k.retry_backoff_max_ms)
                    self.stats["retries"] += 1
                    log.warning("database unreachable, waiting", extra={"fields": {
                        "tries": outages, "backoff_ms": wait, "error": type(exc).__name__}})
                    heartbeat.beat()
                    if stop():
                        return "stopped"
                    self._waited = True
                    self._wait(wait / 1000.0)
                    if stop():
                        return "stopped"
                    continue
                if attempt >= self.k.max_attempts:
                    self._dead_letter(msg, f"failed: {type(exc).__name__}: {exc}", attempt)
                    return "dead_lettered"
                self.stats["retries"] += 1
                wait = backoff_ms(attempt, self.k.retry_backoff_ms, self.k.retry_backoff_max_ms)
                log.warning("stats write failed, retrying", extra={"fields": {
                    "attempt": attempt, "backoff_ms": wait, "error": type(exc).__name__}})
                self.sleep(wait / 1000.0)
        key = "applied" if applied else "duplicates"
        self.stats[key] += 1
        return "applied" if applied else "duplicate"

    def run(self, max_records: int | None = None, idle_timeout_s: float | None = None,
            stop: Callable[[], bool] = lambda: False, heartbeat: Heartbeat | None = None) -> dict:
        heartbeat = heartbeat or Heartbeat()
        self.consumer.subscribe([self.k.answers_topic])
        idle_since = time.monotonic()
        handled = 0
        try:
            while not stop():
                heartbeat.beat()
                msg = self._backlog.popleft() if self._backlog else self.consumer.poll(1.0)
                if msg is None:
                    if idle_timeout_s is not None and time.monotonic() - idle_since > idle_timeout_s:
                        break
                    continue
                if msg.error():
                    log.warning("consumer error", extra={"fields": {"error": str(msg.error())}})
                    continue
                if self.handle(msg, stop, heartbeat) == "stopped":
                    break
                # commit after the database write (or after the DLT write) of this record
                try:
                    self.consumer.commit(message=msg, asynchronous=False)
                except KafkaException as exc:
                    # the partition moved to another member meanwhile: it reads the record again
                    # and finds the event id
                    log.warning("offset not committed", extra={"fields": {"error": str(exc)}})
                handled += 1
                idle_since = time.monotonic()
                if max_records is not None and handled >= max_records:
                    break
        finally:
            self.consumer.close()
        log.info("stats consumer stopped", extra={"fields": self.stats})
        return dict(self.stats)
