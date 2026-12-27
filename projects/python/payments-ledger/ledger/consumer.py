# Kafka consumer that builds the per-merchant daily statement projection from payment
# events: idempotent by event id, commits offsets after the database write, retries with
# backoff, and dead-letters records it can never process.
#
# Author: Animesh Kumar Dubey

"""Merchant statement consumer (group ``<prefix>.merchant-statements``).

Run with ``python -m ledger.consumer``. For each batch:

1. decode and validate every record against schemas/payment-event.v1.json. A record that is
   not JSON, has an unknown schema version, breaks its schema or whose key is not its
   payment id is a poison message: it goes to ``<prefix>.payment-events.v1.dlt`` at once;
2. apply each valid event in its own transaction: insert its event id into
   ``processed_events`` (a duplicate is a no-op) and add its amounts to the statement row.
   A failure is retried with exponential backoff up to ``KAFKA_MAX_ATTEMPTS``. If the
   database is unreachable after that, the consumer stops WITHOUT committing (the batch is
   redelivered after a restart). Any other persistent failure dead-letters the record;
3. only then commit the batch's offsets, synchronously.

Delivery is at least once end to end (outbox relay and consumer), and the event id dedupe
makes every event count exactly once in the projection.
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import threading
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any

from .config import Settings
from .events.codec import OutgoingRecord, PoisonMessage, decode
from .events.kafka import PARTITION_EOF, PublishError, RecordTooLarge, SyncPublisher
from .logging_setup import configure_logging, log_fields

logger = logging.getLogger(__name__)


class ConsumerStopped(RuntimeError):
    """The database or the dead-letter topic stayed unavailable; nothing was committed."""


@dataclass
class ConsumerStats:
    consumed: int = 0
    applied: int = 0
    duplicates: int = 0
    poison: int = 0
    dead_lettered: int = 0
    retries: int = 0
    batches: int = 0
    committed_batches: int = 0
    commit_failures: int = 0
    consumer_errors: int = 0

    def to_dict(self) -> dict[str, int]:
        return asdict(self)


def backoff_ms(attempt: int, base_ms: int, max_ms: int) -> int:
    """Delay before retry ``attempt`` (1 based): base, 2 x base, 4 x base, ... capped."""
    return min(max_ms, base_ms * 2 ** (attempt - 1))


def is_unavailable(exc: BaseException) -> bool:
    """True for errors that mean "the database is not reachable" rather than "this record
    cannot be stored": those must not dead-letter the record."""
    try:
        import psycopg
        from psycopg_pool import PoolTimeout
    except ImportError:  # pragma: no cover - psycopg is a runtime dependency
        return isinstance(exc, ConnectionError)
    return isinstance(exc, psycopg.OperationalError | PoolTimeout | ConnectionError)


def _topic_partition(topic: str, partition: int, offset: int) -> Any:
    from confluent_kafka import TopicPartition

    return TopicPartition(topic, partition, offset)


class StatementConsumer:
    def __init__(
        self,
        settings: Settings,
        consumer: Any,
        dlt_producer: Any,
        store: Any,
        *,
        sleep: Callable[[float], object] | None = None,
        topic_partition: Callable[[str, int, int], Any] = _topic_partition,
    ) -> None:
        self.settings = settings
        self.consumer = consumer
        self.dlt = SyncPublisher(dlt_producer, settings.publish_timeout_s)
        self.store = store
        self.group = settings.statements_group
        self.stats = ConsumerStats()
        self._stop = threading.Event()
        self.sleep = sleep or self._stop.wait
        self._tp = topic_partition

    def stop(self) -> None:
        self._stop.set()

    def run(self, max_messages: int | None = None, idle_timeout_s: float | None = None) -> ConsumerStats:
        self.consumer.subscribe([self.settings.topic_payment_events])
        idle = 0.0
        try:
            while not self._stop.is_set():
                msgs = self.consumer.consume(num_messages=self.settings.consumer_batch, timeout=1.0)
                if not msgs:
                    idle += 1.0
                    if idle_timeout_s is not None and idle >= idle_timeout_s:
                        break
                    continue
                if self.process_batch(msgs):
                    idle = 0.0
                if max_messages is not None and self.stats.consumed >= max_messages:
                    break
        finally:
            self.close()
        return self.stats

    def close(self) -> None:
        logger.info("statement consumer stats %s", json.dumps(self.stats.to_dict(), sort_keys=True))
        try:
            self.dlt.close(5.0)
        finally:
            self.consumer.close()

    def process_batch(self, msgs: list[Any]) -> bool:
        self.stats.batches += 1
        seen: list[Any] = []
        for msg in msgs:
            err = msg.error()
            if err is not None:
                if err.code() != PARTITION_EOF:
                    self.stats.consumer_errors += 1
                    logger.warning("consumer error: %s", err)
                    if err.fatal():
                        raise ConsumerStopped(f"fatal consumer error: {err}")
                continue
            seen.append(msg)
            self.stats.consumed += 1
            try:
                event = decode(msg)
            except PoisonMessage as exc:
                self.stats.poison += 1
                logger.error(
                    "poison record",
                    extra=log_fields(
                        topic=msg.topic(), partition=msg.partition(), offset=msg.offset(), error=str(exc)[:1000]
                    ),
                )
                self._dead_letter(msg, exc, attempts=1, reason="poison")
                continue
            self._apply(msg, event.event_id, event.payload)
        if seen:
            self._commit(seen)
        return bool(seen)

    def _apply(self, msg: Any, event_id: str, payload: dict[str, Any]) -> None:
        attempt = 0
        while True:
            attempt += 1
            try:
                if self.store.apply_statement_event(self.group, event_id, payload):
                    self.stats.applied += 1
                else:
                    self.stats.duplicates += 1
                return
            except Exception as exc:  # noqa: BLE001 - classified below
                if attempt >= self.settings.max_attempts:
                    if is_unavailable(exc):
                        self.stop()
                        raise ConsumerStopped(f"database unavailable after {attempt} attempts: {exc}") from exc
                    logger.error(
                        "event failed after retries; dead-lettering",
                        extra=log_fields(event_id=event_id, attempts=attempt, error=f"{type(exc).__name__}: {exc}"),
                    )
                    self._dead_letter(msg, exc, attempts=attempt, reason="retries-exhausted")
                    return
                delay = backoff_ms(attempt, self.settings.retry_backoff_ms, self.settings.retry_backoff_max_ms)
                self.stats.retries += 1
                logger.warning(
                    "apply failed, retrying",
                    extra=log_fields(event_id=event_id, attempt=attempt, delay_ms=delay, error=type(exc).__name__),
                )
                self.sleep(delay / 1000)
                if self._stop.is_set():
                    raise ConsumerStopped("shutdown during retry; batch not committed") from exc

    def _dead_letter(self, msg: Any, exc: BaseException, attempts: int, reason: str) -> None:
        """Copy key, value and headers to the DLT and add the error and origin as headers."""
        original = [(k, v.encode() if isinstance(v, str) else v) for k, v in (msg.headers() or [])]
        extra = [
            ("dlt-reason", reason),
            ("dlt-error-type", type(exc).__name__),
            ("dlt-error-message", str(exc)[:1000]),
            ("dlt-attempts", str(attempts)),
            ("dlt-original-topic", msg.topic()),
            ("dlt-original-partition", str(msg.partition())),
            ("dlt-original-offset", str(msg.offset())),
            ("dlt-consumer-group", self.group),
            ("dlt-failed-at", datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")),
        ]
        record = OutgoingRecord(
            self.settings.topic_payment_events_dlt,
            msg.key() or b"",
            msg.value() or b"",
            original + [(k, v.encode("utf-8")) for k, v in extra],
        )
        try:
            try:
                self.dlt.publish(record)
            except RecordTooLarge:
                # The added headers put it over the producer's limit. The error and the origin
                # still go to the DLT; the record itself stays readable at its offset.
                omitted = [("dlt-value-omitted", f"{len(record.value)} bytes".encode())]
                slim = [(k, v.encode("utf-8")) for k, v in extra] + omitted
                self.dlt.publish(OutgoingRecord(record.topic, record.key[:1024], b"", slim))
        except PublishError as exc2:
            self.stop()
            raise ConsumerStopped(f"could not dead-letter a record: {exc2}") from exc2
        self.stats.dead_lettered += 1

    def _commit(self, msgs: list[Any]) -> None:
        highest: dict[tuple[str, int], int] = {}
        for msg in msgs:
            key = (msg.topic(), msg.partition())
            highest[key] = max(highest.get(key, -1), msg.offset())
        offsets = [self._tp(t, p, o + 1) for (t, p), o in sorted(highest.items())]
        try:
            self.consumer.commit(offsets=offsets, asynchronous=False)
            self.stats.committed_batches += 1
        except Exception as exc:  # noqa: BLE001
            # Typically a rebalance moved a partition; its records are redelivered to the new
            # owner and the event id dedupe makes that harmless.
            self.stats.commit_failures += 1
            logger.warning("offset commit failed: %s", exc)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build merchant statements from payment events.")
    parser.add_argument("--create-topics", action="store_true")
    parser.add_argument("--max-messages", type=int)
    parser.add_argument("--idle-timeout", type=float)
    args = parser.parse_args(argv)
    configure_logging()
    settings = Settings.from_env()
    if not settings.database_url or not settings.kafka_on:
        parser.error("the consumer needs DATABASE_URL and KAFKA_BOOTSTRAP_SERVERS")
    from .events.kafka import ensure_topics, make_consumer, make_producer
    from .store.postgres import PostgresStore

    if args.create_topics:
        ensure_topics(settings)
    store = PostgresStore.connect(settings)
    worker = StatementConsumer(settings, make_consumer(settings), make_producer(settings, "statements-dlt"), store)
    signal.signal(signal.SIGTERM, lambda *_: worker.stop())
    try:
        stats = worker.run(args.max_messages, args.idle_timeout)
        print(json.dumps(stats.to_dict(), sort_keys=True))
    except KeyboardInterrupt:
        worker.stop()
    finally:
        store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
