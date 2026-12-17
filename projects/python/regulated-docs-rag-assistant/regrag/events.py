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
from collections.abc import Callable
from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from typing import Any

import jsonschema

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


def answer_event(topic: str, audit: dict) -> tuple[str, str, dict, dict]:
    """(topic, key, payload, headers) for one audit record. The event id is derived from the
    request id, so writing the same audit twice yields the same event id."""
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
    headers = {"event_type": "answer.recorded", "schema_version": "1", "request_id": audit["request_id"]}
    return topic, audit["request_id"], payload, headers


def corpus_event(topic: str, doc, action: str) -> tuple[str, str, dict, dict]:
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
        "compression.type": "zstd",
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


def ensure_topics(k: KafkaSettings, admin=None) -> list[str]:
    """Create the topics if missing. Returns the names created."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = admin or AdminClient({"bootstrap.servers": k.bootstrap_servers, **k.security_config()})
    existing = set(admin.list_topics(timeout=10).topics)
    wanted = [NewTopic(t, num_partitions=k.partitions, replication_factor=k.replication_factor,
                       config={"cleanup.policy": "delete", "retention.ms": str(14 * 24 * 3600 * 1000)})
              for t in k.topics if t not in existing]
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


class KafkaPublisher:
    """Synchronous publish of a batch: produce all, flush, check every delivery report."""

    def __init__(self, k: KafkaSettings, producer=None) -> None:
        if producer is None:
            from confluent_kafka import Producer

            producer = Producer(producer_config(k))
        self.producer = producer
        self.timeout = k.publish_timeout_s

    def publish(self, records: list[tuple[str, str, dict, dict]]) -> None:
        errors: list[str] = []

        def on_delivery(err, _msg) -> None:
            if err is not None:
                errors.append(str(err))

        for topic, key, payload, headers in records:
            self.producer.produce(topic, key=key.encode(), value=json.dumps(payload).encode(),
                                  headers=[(k, v.encode()) for k, v in headers.items()], on_delivery=on_delivery)
            self.producer.poll(0)
        remaining = self.producer.flush(self.timeout)
        if remaining:
            raise PublishError(f"{remaining} records not delivered within {self.timeout}s")
        if errors:
            raise PublishError(f"delivery failed: {errors[0]}")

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
            if n == 0:
                time.sleep(poll_interval_s)


def backoff_ms(attempt: int, base_ms: int, max_ms: int) -> int:
    """Exponential backoff: base, 2*base, 4*base, ... capped at max."""
    return min(max_ms, base_ms * (2 ** max(attempt - 1, 0)))


class StatsConsumer:
    """Aggregates answers.v1 into per-document statistics.

    For each record: decode and validate (a poison record goes to the DLT at once), apply it to
    the store (idempotent on event_id), retry a failed write with backoff up to ``max_attempts``
    and then send it to the DLT, and commit the offset only after the record was handled."""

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
        self.stats = {"consumed": 0, "applied": 0, "duplicates": 0, "dead_lettered": 0, "retries": 0}

    def _dead_letter(self, msg, reason: str, attempts: int) -> None:
        headers = list(msg.headers() or []) + [
            ("dlt.reason", reason[:500].encode()), ("dlt.attempts", str(attempts).encode()),
            ("dlt.source", f"{msg.topic()}/{msg.partition()}/{msg.offset()}".encode())]
        self.dlt.produce(self.k.answers_dlt, key=msg.key(), value=msg.value(), headers=headers)
        if self.dlt.flush(self.k.publish_timeout_s):
            raise PublishError("dead-letter record not delivered")
        self.stats["dead_lettered"] += 1
        log.error("record sent to the dead-letter topic", extra={"fields": {
            "reason": reason[:200], "attempts": attempts, "offset": msg.offset(), "partition": msg.partition()}})

    def handle(self, msg) -> str:
        """Process one record; returns applied, duplicate or dead_lettered. Never raises for a
        bad record, so the partition keeps moving."""
        self.stats["consumed"] += 1
        try:
            payload = json.loads(msg.value())
            validate_event(payload, self.schema_dir)
        except (ValueError, TypeError, jsonschema.ValidationError) as exc:
            self._dead_letter(msg, f"invalid: {type(exc).__name__}: {str(exc)[:200]}", 0)
            return "dead_lettered"
        attempt = 0
        while True:
            attempt += 1
            try:
                applied = self.store.apply_answer_event(payload["event_id"], payload)
                break
            except Exception as exc:  # noqa: BLE001 - a store failure is retried, then dead-lettered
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
                msg = self.consumer.poll(1.0)
                if msg is None:
                    if idle_timeout_s is not None and time.monotonic() - idle_since > idle_timeout_s:
                        break
                    continue
                if msg.error():
                    log.warning("consumer error", extra={"fields": {"error": str(msg.error())}})
                    continue
                self.handle(msg)
                # commit after the database write (or after the DLT write) of this record
                self.consumer.commit(message=msg, asynchronous=False)
                handled += 1
                idle_since = time.monotonic()
                if max_records is not None and handled >= max_records:
                    break
        finally:
            self.consumer.close()
        log.info("stats consumer stopped", extra={"fields": self.stats})
        return dict(self.stats)
