# Author: Animesh Kumar Dubey

"""confluent-kafka clients built from Settings. The library is imported lazily, so the
default synchronous path and the unit tests never need it or a broker."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from ..config import Settings

logger = logging.getLogger(__name__)

# librdkafka error codes used by the consumer loop (checked against the library in a test).
PARTITION_EOF = -191


@dataclass(frozen=True)
class TopicSpec:
    name: str
    partitions: int
    config: dict[str, str]


def topic_specs(settings: Settings) -> list[TopicSpec]:
    """The topics this service uses, with the partition counts docker compose creates."""
    week = str(7 * 24 * 3600 * 1000)
    return [
        TopicSpec(settings.topic_uploaded, 3, {"retention.ms": week}),
        TopicSpec(settings.topic_ingested, 3, {"retention.ms": week}),
        TopicSpec(settings.topic_dead_letter, 1, {"retention.ms": str(4 * int(week))}),
        TopicSpec(settings.topic_questions, 3, {"retention.ms": week}),
    ]


def _require_bootstrap(settings: Settings) -> str:
    if not settings.kafka_bootstrap_servers:
        raise ValueError("KAFKA_BOOTSTRAP_SERVERS is not set")
    return settings.kafka_bootstrap_servers


def connection_config(settings: Settings) -> dict[str, Any]:
    """Broker address and security (KAFKA_SECURITY_PROTOCOL, KAFKA_SASL_*,
    KAFKA_SSL_CA_LOCATION), shared by every producer, consumer and admin client."""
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
    """role is "api" (uploads), "worker" (ingested and dead-letter records) or "analytics".

    acks=all plus enable.idempotence=true: a record counts as sent only when every
    in-sync replica has it, and the producer's internal retries cannot create duplicates
    or reorder records within a partition (librdkafka also caps in-flight requests at 5).
    """
    conf: dict[str, Any] = {
        **connection_config(settings),
        "client.id": f"{settings.kafka_client_id}-{role}",
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 5,
        "compression.type": settings.kafka_compression,
        "error_cb": _error_logger(f"{role} producer"),
    }
    if role == "analytics":
        # Bounded local buffer: produce() raises BufferError when it is full, which the
        # AsyncPublisher counts as a drop instead of blocking the request.
        conf["queue.buffering.max.messages"] = settings.analytics_buffer_messages
        conf["message.timeout.ms"] = 30000
    else:
        conf["message.timeout.ms"] = max(1000, int(settings.publish_timeout_s * 1000))
    return conf


def consumer_config(settings: Settings, group_id: str, role: str) -> dict[str, Any]:
    """Manual commits only: the worker commits a record's offset after it is processed."""
    return {
        **connection_config(settings),
        "group.id": group_id,
        "client.id": f"{settings.kafka_client_id}-{role}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "partition.assignment.strategy": "cooperative-sticky",
        "session.timeout.ms": 45000,
        "max.poll.interval.ms": 300000,  # longer than the worker's RECORD_DEADLINE_S
        "error_cb": _error_logger(f"{role} consumer"),
    }


def make_producer(settings: Settings, role: str) -> Any:
    from confluent_kafka import Producer

    return Producer(producer_config(settings, role))


def make_consumer(settings: Settings, group_id: str, role: str) -> Any:
    from confluent_kafka import Consumer

    return Consumer(consumer_config(settings, group_id, role))


def position_of(msg: Any) -> Any:
    """Where a record is, for Consumer.seek: the next poll returns it again."""
    from confluent_kafka import TopicPartition

    return TopicPartition(msg.topic(), msg.partition(), msg.offset())


def admin_config(settings: Settings, timeout_s: float = 15.0) -> dict[str, Any]:
    return {**connection_config(settings), "socket.timeout.ms": int(timeout_s * 1000)}


def make_admin(settings: Settings, timeout_s: float = 15.0) -> Any:
    from confluent_kafka.admin import AdminClient

    return AdminClient(admin_config(settings, timeout_s))


def missing_topics(settings: Settings, specs: list[TopicSpec] | None = None,
                   timeout_s: float = 15.0, admin: Any = None) -> list[str]:
    """Names of the topics that do not exist on the cluster (metadata only, no admin
    rights needed)."""
    admin = admin or make_admin(settings, timeout_s)
    existing = admin.list_topics(timeout=timeout_s).topics
    return [s.name for s in (specs or topic_specs(settings)) if s.name not in existing]


def ensure_topics(settings: Settings, specs: list[TopicSpec] | None = None,
                  timeout_s: float = 15.0, admin: Any = None) -> list[str]:
    """Create missing topics with KAFKA_REPLICATION_FACTOR replicas (1 for the single
    local broker, 3 on a managed cluster). Returns the names created; topics that already
    exist are left alone."""
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import NewTopic

    admin = admin or make_admin(settings, timeout_s)
    specs = specs or topic_specs(settings)
    futures = admin.create_topics(
        [NewTopic(s.name, num_partitions=s.partitions,
                  replication_factor=settings.kafka_replication_factor, config=s.config)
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
