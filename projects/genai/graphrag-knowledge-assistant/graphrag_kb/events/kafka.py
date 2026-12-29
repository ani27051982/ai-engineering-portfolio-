# Author: Animesh Kumar Dubey

"""confluent-kafka client configuration and topic setup.

Producers: acks=all and enable.idempotence=true, so a record counts as written only
when all in-sync replicas have it and the producer's own retries cannot duplicate or
reorder it. Consumers: manual commits only (the workers commit after their database
write). Security settings for managed brokers come from Settings.kafka.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from ..config import Settings


@dataclass(frozen=True)
class TopicSpec:
    name: str
    partitions: int
    config: dict[str, str]


def topic_specs(settings: Settings) -> list[TopicSpec]:
    week = str(7 * 24 * 3600 * 1000)
    month = str(settings.kafka_dlt_retention_days * 24 * 3600 * 1000)
    return [
        TopicSpec(settings.topic_ingested, 3, {"retention.ms": week}),
        TopicSpec(settings.topic_ingested_dlt, 1, {"retention.ms": month}),
        TopicSpec(settings.topic_graph_updated, 1, {"retention.ms": week}),
        TopicSpec(settings.topic_graph_updated_dlt, 1, {"retention.ms": month}),
    ]


def producer_config(settings: Settings, role: str) -> dict[str, Any]:
    return {
        **settings.kafka_client_config(),
        "client.id": f"graphrag-{role}",
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 5,
        "message.timeout.ms": max(1000, int(settings.kafka_publish_timeout_s * 1000)),
    }


def consumer_config(settings: Settings, group_id: str, role: str) -> dict[str, Any]:
    return {
        **settings.kafka_client_config(),
        "group.id": group_id,
        "client.id": f"graphrag-{role}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "partition.assignment.strategy": "cooperative-sticky",
        "session.timeout.ms": 45000,
        "max.poll.interval.ms": 1800000,  # extraction of a long document with a remote model takes a while
    }


def is_too_large(error: Any) -> bool:
    """Whether a KafkaError says that the record exceeds the size limit of the client or broker."""
    from confluent_kafka import KafkaError

    return isinstance(error, KafkaError) and error.code() in {
        KafkaError.MSG_SIZE_TOO_LARGE,
        KafkaError.RECORD_LIST_TOO_LARGE,
    }


def make_producer(settings: Settings, role: str) -> Any:
    from confluent_kafka import Producer

    return Producer(producer_config(settings, role))


def make_consumer(settings: Settings, group_id: str, role: str) -> Any:
    from confluent_kafka import Consumer

    return Consumer(consumer_config(settings, group_id, role))


def ensure_topics(
    settings: Settings, specs: list[TopicSpec] | None = None, replication: int = 1, timeout_s: float = 15.0
) -> list[str]:
    """Create missing topics; existing topics are left alone. Returns the names created."""
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient(settings.kafka_client_config())
    specs = specs or topic_specs(settings)
    futures = admin.create_topics(
        [NewTopic(s.name, num_partitions=s.partitions, replication_factor=replication, config=s.config) for s in specs],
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
    return created
