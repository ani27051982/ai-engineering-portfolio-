# Author: Animesh Kumar Dubey

"""confluent-kafka clients built from Settings. The library is imported lazily, so the
offline default and the unit tests never need it or a broker."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from ..config import Settings

logger = logging.getLogger(__name__)

PARTITION_EOF = -191  # librdkafka RD_KAFKA_RESP_ERR__PARTITION_EOF (checked in a test)


@dataclass(frozen=True)
class TopicSpec:
    name: str
    partitions: int
    config: dict[str, str]


def topic_specs(settings: Settings) -> list[TopicSpec]:
    """The topics this service uses, with the partition counts docker compose creates.

    predictions: 6 partitions, key = request id (one per call). The served record and its mirror copy
    share a key, so they land on the same partition in order, and the consumer group
    can grow to 6 writers. releases: 1 partition, key = model name, so every consumer
    sees promotions and rollbacks in the order they happened.
    """
    day = 24 * 3600 * 1000
    return [
        TopicSpec(settings.topic_predictions, 6, {"retention.ms": str(3 * day)}),
        TopicSpec(settings.topic_predictions_dlq, 1, {"retention.ms": str(14 * day)}),
        TopicSpec(settings.topic_releases, 1, {"retention.ms": str(90 * day)}),
    ]


def _require_bootstrap(settings: Settings) -> str:
    if not settings.kafka_bootstrap_servers:
        raise ValueError("KAFKA_BOOTSTRAP_SERVERS is not set")
    return settings.kafka_bootstrap_servers


def connection_config(settings: Settings) -> dict[str, Any]:
    """bootstrap.servers plus the security settings (KAFKA_SECURITY_PROTOCOL and the SASL
    and TLS settings), shared by every producer, consumer and admin client."""
    return {"bootstrap.servers": _require_bootstrap(settings),
            **settings.kafka_security.client_config()}


def _error_logger(role: str, every_s: float = 60.0) -> Callable[[Any], None]:
    """error_cb for client level errors such as all brokers down. librdkafka keeps
    reconnecting by itself, so this only logs, at most once a minute per error code."""
    last: dict[Any, float] = {}

    def on_error(err: Any) -> None:
        code = err.code() if hasattr(err, "code") else str(err)
        now = time.monotonic()
        if now - last.get(code, -every_s) >= every_s:
            last[code] = now
            logger.warning("kafka %s client error: %s", role, err)

    return on_error


def producer_config(settings: Settings, role: str) -> dict[str, Any]:
    """role is "gateway" (async, never blocks a request) or "log-consumer" (dead letters).

    acks=all plus enable.idempotence=true: a record counts as sent only when every
    in-sync replica has it, and the producer's own retries cannot write it twice or
    reorder records within a partition (librdkafka caps in-flight requests at 5).
    """
    conf: dict[str, Any] = {
        **connection_config(settings),
        "client.id": f"{settings.kafka_client_id}-{role}",
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 20,
        "compression.type": settings.kafka_compression,
        "error_cb": _error_logger(f"{role} producer"),
    }
    if role == "gateway":
        # Bounded local buffer: produce() raises BufferError when it is full, which the
        # AsyncPublisher counts as a drop instead of blocking the request.
        conf["queue.buffering.max.messages"] = settings.kafka_buffer_messages
        conf["message.timeout.ms"] = 30_000
    else:
        conf["message.timeout.ms"] = max(1000, int(settings.publish_timeout_s * 1000))
    return conf


def consumer_config(settings: Settings, group_id: str | None = None) -> dict[str, Any]:
    """Manual commits only: the log consumer commits after its Postgres transaction."""
    return {
        **connection_config(settings),
        "group.id": group_id or settings.log_consumer_group,
        "client.id": f"{settings.kafka_client_id}-log-consumer",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "partition.assignment.strategy": "cooperative-sticky",
        "session.timeout.ms": 45_000,
        "max.poll.interval.ms": 300_000,
        "error_cb": _error_logger("log-consumer consumer"),
    }


def make_producer(settings: Settings, role: str) -> Any:
    from confluent_kafka import Producer

    return Producer(producer_config(settings, role))


def make_consumer(settings: Settings, group_id: str | None = None) -> Any:
    from confluent_kafka import Consumer

    return Consumer(consumer_config(settings, group_id))


def admin_config(settings: Settings, timeout_s: float = 15.0) -> dict[str, Any]:
    return {**connection_config(settings), "socket.timeout.ms": int(timeout_s * 1000)}


def ensure_topics(settings: Settings, specs: list[TopicSpec] | None = None,
                  timeout_s: float = 15.0) -> list[str]:
    """Create missing topics with KAFKA_REPLICATION_FACTOR replicas (1 for a single local
    broker, 3 on MSK and Managed Kafka). Returns the names created; topics that already
    exist are left alone."""
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient(admin_config(settings, timeout_s))
    specs = specs or topic_specs(settings)
    replication = settings.kafka_replication_factor
    futures = admin.create_topics(
        [NewTopic(s.name, num_partitions=s.partitions, replication_factor=replication,
                  config=s.config)
         for s in specs],
        operation_timeout=timeout_s, request_timeout=timeout_s,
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
    return created
