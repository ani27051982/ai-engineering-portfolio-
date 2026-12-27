# The transactional outbox relay: reads unpublished outbox rows in order and publishes them
# to Kafka (or, offline, applies them to the in-process statement projection).
#
# Author: Animesh Kumar Dubey

"""Outbox relay.

The payment transition and its outbox row commit in one database transaction, so an event
exists exactly when its state change does. The relay then publishes rows in id order and
marks them published. Delivery is at least once: a crash after the broker's ack but before
the row is marked resends it, and consumers dedupe by event id.

Only one relay publishes at a time (Postgres: a transaction-scoped advisory lock), which
keeps the per-payment order of events on the topic. A failed publish stops the pass, leaves
the row pending with its error and attempt count, and the next pass retries it.

Run inside the API process (OUTBOX_RELAY_ENABLED, default on) or on its own with
``python -m ledger.relay``.
"""

from __future__ import annotations

import argparse
import logging
import threading
from collections.abc import Callable
from datetime import datetime
from functools import partial
from typing import Any

from .config import Settings
from .events.codec import OutgoingRecord, encode
from .ids import utc_now
from .logging_setup import configure_logging, log_fields
from .metrics import Metrics
from .store.base import Store
from .store.models import OutboxRecord

logger = logging.getLogger(__name__)


class KafkaOutboxPublisher:
    """Publishes an outbox row to Kafka and waits for the acknowledgement. When the topics
    could not be created yet, each pass tries that first (``ensure_topics`` is then set)."""

    def __init__(self, sync_publisher: Any, ensure_topics: Callable[[], object] | None = None) -> None:
        self.sync = sync_publisher
        self.ensure_topics = ensure_topics

    def __call__(self, row: OutboxRecord) -> None:
        if self.ensure_topics is not None:
            self.ensure_topics()
            self.ensure_topics = None
        self.sync.publish(to_record(row))

    def close(self) -> None:
        self.sync.close()


class LocalProjectionPublisher:
    """Offline stand-in for Kafka plus the statement consumer: applies each event to the
    statement projection in the same store, deduplicated by event id like the consumer."""

    def __init__(self, store: Store, group: str) -> None:
        self.store = store
        self.group = group

    def __call__(self, row: OutboxRecord) -> None:
        self.store.apply_statement_event(self.group, row.event_id, row.payload)

    def close(self) -> None:
        return None


def to_record(row: OutboxRecord) -> OutgoingRecord:
    return encode(row.topic, row.key, row.payload, row.headers, outbox_id=row.id)


class OutboxRelay:
    def __init__(
        self,
        store: Store,
        publish: Callable[[OutboxRecord], None],
        metrics: Metrics,
        batch: int = 200,
        interval_s: float = 0.5,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.store = store
        self.publish = publish
        self.metrics = metrics
        self.batch = batch
        self.interval_s = interval_s
        self.clock = clock
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def run_once(self) -> tuple[int, int]:
        """One pass: (rows published, failures). Never raises; errors are logged."""
        try:
            published, failed = self.store.relay_outbox(self.batch, self.publish, self.clock)
        except Exception:  # noqa: BLE001 - the loop must survive a database hiccup
            logger.exception("outbox relay pass failed")
            self.metrics.inc("ledger_outbox_publish_failures_total")
            return 0, 1
        if published:
            self.metrics.inc("ledger_outbox_published_total", published)
        if failed:
            self.metrics.inc("ledger_outbox_publish_failures_total", failed)
            logger.warning("outbox publish failed; will retry", extra=log_fields(published=published))
        return published, failed

    def drain(self, max_passes: int = 1000) -> int:
        """Publish until nothing is pending (tests and the demo). Returns rows published."""
        total = 0
        for _ in range(max_passes):
            published, failed = self.run_once()
            total += published
            if failed or published == 0:
                break
        return total

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, name="outbox-relay", daemon=True)
        self._thread.start()

    def _loop(self) -> None:
        logger.info("outbox relay started", extra=log_fields(interval_s=self.interval_s, batch=self.batch))
        while not self._stop.is_set():
            published, failed = self.run_once()
            # A full batch means there is more: go again at once. Otherwise wait (longer
            # after a failure, so a broker outage does not spin).
            if published >= self.batch and not failed:
                continue
            self._stop.wait(self.interval_s * (4 if failed else 1))

    def stop(self, timeout_s: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout_s)


def build_publisher(settings: Settings, store: Store) -> Any:
    if settings.kafka_on:
        from .events.kafka import SyncPublisher, ensure_topics, make_producer

        pending = None
        if settings.kafka_create_topics:
            try:
                ensure_topics(settings)
            except Exception as exc:  # noqa: BLE001 - payments must not wait for Kafka: the outbox keeps the events
                logger.warning("could not create the kafka topics; the relay tries again: %r", exc)
                pending = partial(ensure_topics, settings)
        sync = SyncPublisher(make_producer(settings, "outbox-relay"), settings.publish_timeout_s)
        return KafkaOutboxPublisher(sync, pending)
    return LocalProjectionPublisher(store, settings.statements_group)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Relay the transactional outbox to Kafka.")
    parser.add_argument("--create-topics", action="store_true")
    parser.add_argument("--once", action="store_true", help="drain once and exit")
    args = parser.parse_args(argv)
    configure_logging()
    settings = Settings.from_env()
    if not settings.database_url or not settings.kafka_on:
        parser.error("the standalone relay needs DATABASE_URL and KAFKA_BOOTSTRAP_SERVERS")
    if args.create_topics:
        from .events.kafka import ensure_topics

        ensure_topics(settings)
    from .store import build_store

    store = build_store(settings)
    publisher = build_publisher(settings, store)
    relay = OutboxRelay(store, publisher, Metrics(), settings.outbox_batch, settings.outbox_relay_interval_s)
    try:
        if args.once:
            print("published", relay.drain())
        else:
            relay.start()
            threading.Event().wait()
    except KeyboardInterrupt:
        pass
    finally:
        relay.stop()
        publisher.close()
        store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
