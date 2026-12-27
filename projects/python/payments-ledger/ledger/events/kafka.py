# confluent-kafka clients built from Settings: topic specs, an idempotent producer, a
# manual-commit consumer, topic creation and a synchronous publisher that waits for acks.
#
# Author: Animesh Kumar Dubey

"""The library is imported lazily, so the offline default and the unit tests never need it
or a broker. Every client takes any object with the same methods, so tests pass fakes."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from ..config import Settings
from .codec import OutgoingRecord

logger = logging.getLogger(__name__)

PARTITION_EOF = -191  # librdkafka RD_KAFKA_RESP_ERR__PARTITION_EOF
MSG_SIZE_TOO_LARGE = 10  # RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE


class PublishError(RuntimeError):
    """The broker did not acknowledge the record in time, or rejected it."""


class RecordTooLarge(PublishError):
    """The record is over the size limit: sending it again cannot help."""


def _publish_error(what: str, err: Any) -> PublishError:
    too_large = hasattr(err, "code") and err.code() == MSG_SIZE_TOO_LARGE
    return (RecordTooLarge if too_large else PublishError)(f"{what}: {err}")


@dataclass(frozen=True)
class TopicSpec:
    name: str
    partitions: int
    config: dict[str, str]


def topic_specs(settings: Settings) -> list[TopicSpec]:
    """payment-events: KAFKA_PARTITIONS partitions (6), key = payment id, so all events of one
    payment stay in order on one partition while different payments spread out. The DLT has
    one partition and a long retention, for inspection and replay."""
    day = 24 * 3600 * 1000
    return [
        TopicSpec(settings.topic_payment_events, settings.kafka_partitions, {"retention.ms": str(7 * day)}),
        TopicSpec(settings.topic_payment_events_dlt, 1, {"retention.ms": str(30 * day)}),
    ]


def connection_config(settings: Settings) -> dict[str, Any]:
    if not settings.kafka_bootstrap_servers:
        raise ValueError("KAFKA_BOOTSTRAP_SERVERS is not set")
    return {"bootstrap.servers": settings.kafka_bootstrap_servers, **settings.kafka_security.client_config()}


def _error_logger(role: str, every_s: float = 60.0) -> Callable[[Any], None]:
    """Client level errors (all brokers down...) are logged at most once a minute per code;
    librdkafka reconnects by itself."""
    last: dict[Any, float] = {}

    def on_error(err: Any) -> None:
        code = err.code() if hasattr(err, "code") else str(err)
        now = time.monotonic()
        if now - last.get(code, -every_s) >= every_s:
            last[code] = now
            logger.warning("kafka %s client error: %s", role, err)

    return on_error


def producer_config(settings: Settings, role: str) -> dict[str, Any]:
    """acks=all plus enable.idempotence: a record counts as sent only when every in-sync
    replica has it, and the producer's own retries never duplicate or reorder it within a
    partition. The outbox relay still delivers at least once (a crash between the ack and
    marking the row published resends it), so consumers dedupe by event id."""
    return {
        **connection_config(settings),
        "client.id": f"{settings.kafka_client_id}-{role}",
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 5,
        "compression.type": settings.kafka_compression,
        "message.timeout.ms": max(1000, int(settings.publish_timeout_s * 1000)),
        "error_cb": _error_logger(f"{role} producer"),
    }


def consumer_config(settings: Settings, group_id: str | None = None) -> dict[str, Any]:
    """Manual commits only: the statement consumer commits after its Postgres transaction."""
    return {
        **connection_config(settings),
        "group.id": group_id or settings.statements_group,
        "client.id": f"{settings.kafka_client_id}-statements",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "partition.assignment.strategy": "cooperative-sticky",
        "session.timeout.ms": 45_000,
        "max.poll.interval.ms": 300_000,
        "error_cb": _error_logger("statements consumer"),
    }


def make_producer(settings: Settings, role: str) -> Any:
    from confluent_kafka import Producer

    return Producer(producer_config(settings, role))


def make_consumer(settings: Settings, group_id: str | None = None) -> Any:
    from confluent_kafka import Consumer

    return Consumer(consumer_config(settings, group_id))


def ensure_topics(settings: Settings, specs: list[TopicSpec] | None = None, timeout_s: float = 15.0) -> list[str]:
    """Create missing topics with KAFKA_REPLICATION_FACTOR replicas; returns the names created."""
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({**connection_config(settings), "socket.timeout.ms": int(timeout_s * 1000)})
    specs = specs or topic_specs(settings)
    futures = admin.create_topics(
        [
            NewTopic(
                s.name,
                num_partitions=s.partitions,
                replication_factor=settings.kafka_replication_factor,
                config=s.config,
            )
            for s in specs
        ],
        operation_timeout=timeout_s,
        request_timeout=timeout_s,
    )
    created = []
    for name, future in futures.items():
        try:
            future.result(timeout=timeout_s)
            created.append(name)
        except KafkaException as exc:
            if exc.args and exc.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                continue
            raise
    if created:
        logger.info("created kafka topics %s", ", ".join(created))
    return created


class SyncPublisher:
    """Waits for the broker's acknowledgement and raises PublishError if it does not come."""

    def __init__(self, producer: Any, timeout_s: float = 10.0) -> None:
        self.producer = producer
        self.timeout_s = timeout_s
        self.published = 0
        self.failed = 0

    def publish(self, record: OutgoingRecord) -> None:
        done = threading.Event()
        box: dict[str, Any] = {}

        def on_delivery(err: Any, msg: Any) -> None:
            box["err"] = err
            done.set()

        try:
            self.producer.produce(
                record.topic, value=record.value, key=record.key, headers=record.headers, on_delivery=on_delivery
            )
        except BufferError as exc:
            self.failed += 1
            raise PublishError(f"producer queue full: {exc}") from exc
        except Exception as exc:  # KafkaException: refused before it was queued
            self.failed += 1
            raise _publish_error(f"record for {record.topic} refused", exc.args[0] if exc.args else exc) from exc
        deadline = time.monotonic() + self.timeout_s
        while not done.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self.failed += 1
                raise PublishError(f"no acknowledgement from Kafka within {self.timeout_s:g}s for {record.topic}")
            self.producer.poll(min(0.1, remaining))  # serves delivery callbacks
        if box["err"] is not None:
            self.failed += 1
            raise _publish_error(f"delivery to {record.topic} failed", box["err"])
        self.published += 1

    def close(self, timeout_s: float = 5.0) -> int:
        try:
            return self.producer.flush(timeout_s)
        except Exception:  # noqa: BLE001
            logger.exception("producer flush failed")
            return -1
