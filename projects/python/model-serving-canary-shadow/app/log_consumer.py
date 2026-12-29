# Author: Animesh Kumar Dubey

"""The prediction log writer: consumes prediction.logged and writes Postgres.

Run it with ``python -m app.log_consumer`` (one or more processes in the consumer group
``model-serving-log-writer``; at most one per partition does work).

For each batch of up to ``KAFKA_LOG_CONSUMER_BATCH`` records:

1. decode and validate every record. A record that is not JSON, has the wrong event
   type, an unknown schema version, breaks its schema or whose key is not its
   request_id is a poison message: it goes to the dead-letter topic at once, because
   retrying cannot fix it;
2. insert the valid rows into ``prediction_log`` in one statement with ON CONFLICT DO
   NOTHING. While the database is away (connection lost, timeout, a migration that is not
   applied yet) the consumer waits and tries again, with a growing pause up to
   ``KAFKA_RETRY_BACKOFF_MAX_MS``, until it is back or the process is told to stop. Any
   other error is tried ``KAFKA_MAX_ATTEMPTS`` times and then stops the consumer without a
   commit. If the database rejects the data itself (a check constraint), the batch is
   retried row by row and only the rejected rows go to the dead-letter topic;
3. only then commit the batch's offsets, synchronously.

Delivery is at least once: a crash anywhere before step 3 redelivers the batch, and the
unique key (model_name, window_id, request_id, version) makes the second insert a no-op,
so the comparison report never counts a record twice.
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import threading
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from .config import Settings
from .events import PREDICTION_LOGGED
from .events.codec import (
    H_CORRELATION_ID,
    OutgoingRecord,
    PoisonMessage,
    decode,
    headers_to_dict,
    iso,
)
from .events.kafka import PARTITION_EOF
from .events.publishers import PublishError, RecordTooLarge, SyncPublisher
from .outage import is_outage, is_rejection
from .pg_log import event_to_row

logger = logging.getLogger(__name__)


class LogWriterStopped(RuntimeError):
    """The dead-letter topic is unavailable, the insert keeps failing for a reason that is not
    an outage, or a shutdown during an outage; stopped without committing."""


@dataclass
class ConsumerStats:
    consumed: int = 0
    inserted: int = 0
    duplicates: int = 0
    poison: int = 0
    rejected_by_database: int = 0
    dead_lettered: int = 0
    db_retries: int = 0
    batches: int = 0
    committed_batches: int = 0
    commit_failures: int = 0
    consumer_errors: int = 0
    lag: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def backoff_ms(attempt: int, base_ms: int, max_ms: int) -> int:
    """Delay before retry number ``attempt`` (1 based): base, 2 x base, 4 x base, capped."""
    return min(max_ms, base_ms * 2 ** (attempt - 1))


def _topic_partition(topic: str, partition: int, offset: int) -> Any:
    from confluent_kafka import TopicPartition

    return TopicPartition(topic, partition, offset)


class PredictionLogConsumer:
    def __init__(self, settings: Settings, consumer: Any, dlq_producer: Any, pg_log: Any, *,
                 sleep: Callable[[float], object] | None = None,
                 topic_partition: Callable[[str, int, int], Any] = _topic_partition) -> None:
        self.settings = settings
        self.consumer = consumer
        self.dlq = SyncPublisher(dlq_producer, settings.publish_timeout_s)
        self.pg_log = pg_log
        self.stats = ConsumerStats()
        self._stop = threading.Event()
        self.sleep = sleep or self._stop.wait  # backoff ends at once on shutdown
        self._tp = topic_partition
        self.last_poll = time.monotonic()

    # ---- lifecycle ------------------------------------------------------------
    def stop(self) -> None:
        self._stop.set()

    def _on_assign(self, consumer: Any, partitions: list[Any]) -> None:
        logger.info("assigned %s", ", ".join(f"{p.topic}[{p.partition}]" for p in partitions))

    def _on_revoke(self, consumer: Any, partitions: list[Any]) -> None:
        # Offsets are committed after every batch, so nothing is pending here.
        logger.info("revoked %s", ", ".join(f"{p.topic}[{p.partition}]" for p in partitions))

    def run(self, max_messages: int | None = None, idle_timeout_s: float | None = None,
            stats_interval_s: float = 30.0, lag_interval_s: float = 10.0) -> ConsumerStats:
        self.consumer.subscribe([self.settings.topic_predictions], on_assign=self._on_assign,
                                on_revoke=self._on_revoke)
        last_record = last_stats = last_lag = time.monotonic()
        try:
            while not self._stop.is_set():
                msgs = self.consumer.consume(num_messages=self.settings.log_consumer_batch,
                                             timeout=1.0)
                now = self.last_poll = time.monotonic()
                # The consumer is only ever called from this thread; /metrics reads the
                # lag computed here instead of querying the consumer itself.
                if now - last_lag >= lag_interval_s:
                    self.stats.lag = self.consumer_lag()
                    last_lag = now
                if now - last_stats >= stats_interval_s:
                    self.log_stats()
                    last_stats = now
                if not msgs:
                    if idle_timeout_s is not None and now - last_record >= idle_timeout_s:
                        break
                    continue
                if self.process_batch(msgs):
                    last_record = now
                if max_messages is not None and self.stats.consumed >= max_messages:
                    break
        finally:
            self.close()
        return self.stats

    def close(self) -> None:
        """Log final stats, flush the dead-letter producer, leave the group. Every
        processed batch was already committed, so close commits nothing new."""
        self.log_stats()
        try:
            self.dlq.close(5.0)
        finally:
            self.consumer.close()

    def log_stats(self) -> None:
        self.stats.lag = self.consumer_lag()
        logger.info("log consumer stats %s", json.dumps(self.stats.to_dict(), sort_keys=True))

    def consumer_lag(self) -> dict[str, int]:
        """Records not yet consumed, per assigned partition (high watermark - position)."""
        lag: dict[str, int] = {}
        try:
            partitions = self.consumer.assignment()
            positions = self.consumer.position(partitions) if partitions else []
            for tp in positions:
                low, high = self.consumer.get_watermark_offsets(tp, timeout=2.0, cached=False)
                position = tp.offset if tp.offset >= 0 else low
                lag[f"{tp.topic}[{tp.partition}]"] = max(0, high - position)
        except Exception as exc:  # noqa: BLE001 - lag is informational
            logger.debug("consumer lag unavailable: %s", exc)
        return lag

    # ---- one batch ------------------------------------------------------------
    def process_batch(self, msgs: list[Any]) -> bool:
        """Write a batch and commit it. Returns True if it held at least one record.
        Raises LogWriterStopped (nothing committed) when Postgres or the dead-letter topic
        stays unavailable."""
        self.stats.batches += 1
        records: list[tuple[Any, dict[str, Any]]] = []
        seen: list[Any] = []
        for msg in msgs:
            err = msg.error()
            if err is not None:
                if err.code() != PARTITION_EOF:
                    self.stats.consumer_errors += 1
                    logger.warning("consumer error: %s", err)
                    if err.fatal():
                        raise LogWriterStopped(f"fatal consumer error: {err}")
                continue
            seen.append(msg)
            self.stats.consumed += 1
            try:
                event = decode(msg, PREDICTION_LOGGED, key_field="request_id")
                records.append((msg, event_to_row(event.payload,
                                                  event.headers.get(H_CORRELATION_ID))))
            except (PoisonMessage, ValueError, KeyError) as exc:
                self.stats.poison += 1
                logger.error("poison record %s[%s]@%s: %s", msg.topic(), msg.partition(),
                             msg.offset(), exc)
                self._dead_letter(msg, exc, attempts=1, reason="poison")
        if records:
            self._write(records)
        if seen:
            self._commit(seen)
        return bool(seen)

    def _write(self, records: list[tuple[Any, dict[str, Any]]]) -> None:
        try:
            self._insert([row for _, row in records])
        except Exception as exc:  # noqa: BLE001
            if not is_rejection(exc):
                raise
            self._write_one_by_one(records)

    def _insert(self, rows: list[dict[str, Any]]) -> None:
        """Insert, waiting out an outage. Raises what the database says of refused data."""
        attempt = failures = 0
        while True:
            attempt += 1
            try:
                inserted = self.pg_log.insert_rows(rows)
                self.stats.inserted += inserted
                self.stats.duplicates += len(rows) - inserted
                return
            except Exception as exc:  # noqa: BLE001 - connection lost, pool timeout...
                if is_rejection(exc):
                    raise
                failures += not is_outage(exc)
                if failures >= self.settings.max_attempts:
                    self.stop()
                    raise LogWriterStopped(
                        f"insert failed {failures} times, not an outage: {exc}") from exc
                delay = backoff_ms(min(attempt, 30), self.settings.retry_backoff_ms,
                                   self.settings.retry_backoff_max_ms)
                self.stats.db_retries += 1
                logger.warning("insert of %d rows failed (attempt %d), trying again in %d ms: %s",
                               len(rows), attempt, delay, exc)
                self.last_poll = time.monotonic()  # waiting is not hanging: stay alive
                self.sleep(delay / 1000)
                if self._stop.is_set():
                    raise LogWriterStopped("shutdown during retry; batch not committed") from exc

    def _write_one_by_one(self, records: list[tuple[Any, dict[str, Any]]]) -> None:
        for msg, row in records:
            self.last_poll = time.monotonic()
            try:
                self._insert([row])
            except Exception as exc:  # noqa: BLE001
                if not is_rejection(exc):
                    raise
                self.stats.rejected_by_database += 1
                self._dead_letter(msg, exc, attempts=1, reason="rejected-by-database")

    def _dead_letter(self, msg: Any, exc: BaseException, attempts: int, reason: str) -> None:
        """Copy the original key, value and headers to the dead-letter topic and add the
        error and the record's origin as headers, so it can be inspected and replayed."""
        original = [(k, v.encode() if isinstance(v, str) else v)
                    for k, v in (msg.headers() or [])]
        timestamp = msg.timestamp()[1] if hasattr(msg, "timestamp") else 0
        dlq_headers = [
            ("dlq-reason", reason),
            ("dlq-error-type", type(exc).__name__),
            ("dlq-error-message", str(exc)[:1000]),
            ("dlq-attempts", str(attempts)),
            ("dlq-original-topic", msg.topic()),
            ("dlq-original-partition", str(msg.partition())),
            ("dlq-original-offset", str(msg.offset())),
            ("dlq-original-timestamp", str(timestamp)),
            ("dlq-consumer-group", self.settings.log_consumer_group),
            ("dlq-failed-at", iso()),
        ]
        extra = [(k, v.encode("utf-8", errors="backslashreplace")) for k, v in dlq_headers]
        topic, key = self.settings.topic_predictions_dlq, msg.key() or b""
        value = msg.value() or b""
        try:
            try:
                self.dlq.publish(OutgoingRecord(topic, key, value, original + extra))
            except RecordTooLarge:
                # The added headers put it over the limit. The error and the origin still go
                # to the dead-letter topic; the record itself stays readable at its offset.
                omitted = ("dlq-value-omitted", f"{len(value)} bytes".encode())
                self.dlq.publish(OutgoingRecord(topic, key[:1024], b"", [*extra, omitted]))
        except PublishError as exc2:
            # Not committing and not moving on: the batch is delivered again after a
            # restart, when the broker is reachable.
            self.stop()
            raise LogWriterStopped(f"could not dead-letter a record: {exc2}") from exc2
        self.stats.dead_lettered += 1

    def _commit(self, msgs: list[Any]) -> None:
        """Commit the next offset of every partition seen in the batch."""
        highest: dict[tuple[str, int], int] = {}
        for msg in msgs:
            key = (msg.topic(), msg.partition())
            highest[key] = max(highest.get(key, -1), msg.offset())
        offsets = [self._tp(t, p, o + 1) for (t, p), o in sorted(highest.items())]
        try:
            self.consumer.commit(offsets=offsets, asynchronous=False)
            self.stats.committed_batches += 1
        except Exception as exc:  # noqa: BLE001
            # Typically a rebalance took a partition away. Its records are delivered
            # again to the new owner, and the unique key makes that harmless.
            self.stats.commit_failures += 1
            logger.warning("offset commit failed: %s", exc)

    # ---- metrics --------------------------------------------------------------
    def render_metrics(self) -> str:
        s = self.stats
        lines = []
        for name in ("consumed", "inserted", "duplicates", "poison", "rejected_by_database",
                     "dead_lettered", "db_retries", "batches", "committed_batches",
                     "commit_failures", "consumer_errors"):
            metric = f"log_consumer_{name}_total"
            lines += [f"# TYPE {metric} counter", f"{metric} {getattr(s, name)}"]
        lines.append("# HELP log_consumer_lag Records behind the high watermark, per partition.")
        lines.append("# TYPE log_consumer_lag gauge")
        for partition, value in sorted(s.lag.items()):
            lines.append(f'log_consumer_lag{{partition="{partition}"}} {value}')
        return "\n".join(lines) + "\n"


def describe_dead_letter(msg: Any) -> dict[str, Any]:
    """A dead-letter record as a dict (for logs and tests)."""
    return {"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset(),
            "key": (msg.key() or b"").decode("utf-8", errors="replace"),
            "headers": headers_to_dict(msg.headers())}


def serve_metrics(worker: PredictionLogConsumer, port: int,
                  stale_after_s: float = 60.0) -> ThreadingHTTPServer:
    """/healthz (200 while the poll loop is alive) and /metrics for Kubernetes probes."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/healthz":
                alive = time.monotonic() - worker.last_poll < stale_after_s
                body, status = (b"ok\n", 200) if alive else (b"stalled\n", 503)
            elif self.path == "/metrics":
                body, status = worker.render_metrics().encode(), 200
            else:
                body, status = b"not found\n", 404
            self.send_response(status)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args: Any) -> None:
            pass

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, name="metrics-http", daemon=True).start()
    return server


def main(argv: list[str] | None = None) -> int:
    import os

    parser = argparse.ArgumentParser(description="Write prediction.logged events to Postgres.")
    parser.add_argument("--max-messages", type=int, default=None)
    parser.add_argument("--idle-timeout", type=float, default=None,
                        help="exit after this many seconds without records")
    parser.add_argument("--metrics-port", type=int,
                        default=int(os.getenv("LOG_CONSUMER_METRICS_PORT", "9102")),
                        help="port for /healthz and /metrics; 0 disables")
    parser.add_argument("--create-topics", action="store_true",
                        help="create the topics if missing, with KAFKA_REPLICATION_FACTOR "
                             "replicas (also on when KAFKA_CREATE_TOPICS=true)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")

    settings = Settings.from_env()
    if not settings.database_url or not settings.kafka_bootstrap_servers:
        parser.error("the log consumer needs DATABASE_URL and KAFKA_BOOTSTRAP_SERVERS")

    from .db import make_pool, migrate
    from .events.kafka import ensure_topics, make_consumer, make_producer
    from .pg_log import PostgresPredictionLog

    if args.create_topics or settings.kafka_create_topics:
        print("created topics:", ensure_topics(settings) or "none (all exist)")
    pool = make_pool(settings.database_url, 1, 4, application_name="model-serving-log-consumer",
                     statement_timeout_s=20)
    server = None
    try:
        if settings.db_migrate_on_start:
            migrate(pool)
        worker = PredictionLogConsumer(settings, make_consumer(settings),
                                       make_producer(settings, "log-consumer"),
                                       PostgresPredictionLog(pool))
        if args.metrics_port:
            server = serve_metrics(worker, args.metrics_port)

        def on_signal(signum: int, _frame: Any) -> None:
            logger.info("signal %d: finishing the current batch, then exiting", signum)
            worker.stop()

        signal.signal(signal.SIGTERM, on_signal)
        signal.signal(signal.SIGINT, on_signal)
        try:
            stats = worker.run(args.max_messages, args.idle_timeout)
        except LogWriterStopped as exc:
            logger.error("stopped without committing: %s", exc)
            return 2
    finally:
        if server is not None:
            server.shutdown()
            server.server_close()
        pool.close()
    print(json.dumps(stats.to_dict(), sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
