"""Kafka settings, client configuration and the small client surface the coordinator and workers use.

The code talks to Producer, Consumer and AdminClient objects from confluent-kafka through a factory, so
tests and the `memory` transport can inject MemoryBus (same method names and signatures) instead.
confluent-kafka is imported only when the Kafka transport is used.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol

from .messages import Headers


class KafkaUnavailable(RuntimeError):
    """The broker could not be reached or a topic is missing; the command exits 2."""


class DeliveryError(RuntimeError):
    """A produced message was not acknowledged by the broker."""


@dataclass(frozen=True)
class KafkaSettings:
    bootstrap_servers: str
    trials_topic: str = "evalh.trials"
    results_topic: str = "evalh.results"
    runs_topic: str = "evalh.runs"
    dlq_topic: str = "evalh.trials.dlq"
    worker_group: str = "evalh-workers"
    client_id: str = "evalh"
    replication_factor: int = 1
    # Partition counts used by `evalh topics`. Trials: the most workers that can run in parallel.
    partitions: dict[str, int] = field(default_factory=dict)
    delivery_timeout_s: float = 30.0
    metadata_timeout_s: float = 10.0

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> KafkaSettings:
        servers = env.get("KAFKA_BOOTSTRAP_SERVERS", "").strip()
        if not servers:
            raise ValueError("Kafka needs KAFKA_BOOTSTRAP_SERVERS (for example localhost:9092)")
        s = cls(
            bootstrap_servers=servers,
            trials_topic=env.get("KAFKA_TOPIC_TRIALS", cls.trials_topic),
            results_topic=env.get("KAFKA_TOPIC_RESULTS", cls.results_topic),
            runs_topic=env.get("KAFKA_TOPIC_RUNS", cls.runs_topic),
            dlq_topic=env.get("KAFKA_TOPIC_DLQ", cls.dlq_topic),
            worker_group=env.get("KAFKA_WORKER_GROUP", cls.worker_group),
            client_id=env.get("KAFKA_CLIENT_ID", cls.client_id),
            replication_factor=int(env.get("KAFKA_REPLICATION_FACTOR", "1")),
            delivery_timeout_s=float(env.get("KAFKA_DELIVERY_TIMEOUT_S", "30")),
            metadata_timeout_s=float(env.get("KAFKA_METADATA_TIMEOUT_S", "10")),
        )
        return s

    def topic_partitions(self) -> dict[str, int]:
        defaults = {self.trials_topic: 6, self.results_topic: 3, self.runs_topic: 3, self.dlq_topic: 1}
        return {**defaults, **self.partitions}

    def topic_configs(self) -> dict[str, dict[str, str]]:
        # Run history is what `evalh trend` reads, so it is kept until deleted. The key is the suite
        # name, so compaction would keep only the latest run per suite: plain deletion policy, no limit.
        return {self.runs_topic: {"retention.ms": "-1"}}

    def producer_config(self, client_id: str) -> dict[str, Any]:
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": client_id,
            # The broker acknowledges only once every in-sync replica has the write, and the idempotent
            # producer (sequence numbers per partition) turns its own internal retries into exactly one
            # write in the original order, so a retried send never duplicates or reorders a trial.
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
            "delivery.timeout.ms": int(self.delivery_timeout_s * 1000),
        }

    def worker_consumer_config(self, client_id: str) -> dict[str, Any]:
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": client_id,
            "group.id": self.worker_group,
            # Offsets are committed by hand, after the result is acknowledged (at-least-once).
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
            # A trial can be a slow model call; the worker polls between trials, so allow 10 minutes.
            "max.poll.interval.ms": 600_000,
            "partition.assignment.strategy": "cooperative-sticky",
        }

    def reader_consumer_config(self, client_id: str, group_id: str) -> dict[str, Any]:
        """For readers that assign partitions themselves (coordinator, trend) and never commit."""
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": client_id,
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }

    def admin_config(self) -> dict[str, Any]:
        return {"bootstrap.servers": self.bootstrap_servers, "client.id": f"{self.client_id}-admin"}


class ClientFactory(Protocol):
    def producer(self, config: dict[str, Any]) -> Any: ...
    def consumer(self, config: dict[str, Any]) -> Any: ...
    def admin(self, config: dict[str, Any]) -> Any: ...
    def topic_partition(self, topic: str, partition: int, offset: int = -1001) -> Any: ...
    def new_topic(self, topic: str, num_partitions: int, replication_factor: int,
                  config: dict[str, str] | None = None) -> Any: ...
    def is_topic_exists_error(self, exc: BaseException) -> bool: ...


class ConfluentFactory:
    """Real clients from confluent-kafka (librdkafka)."""

    def __init__(self) -> None:
        try:
            import confluent_kafka
            from confluent_kafka import admin as ck_admin
        except ImportError as exc:  # only the kafka transport needs it
            raise ValueError("the kafka transport needs the confluent-kafka package (requirements.txt)") from exc

        self._ck = confluent_kafka
        self._admin = ck_admin

    def producer(self, config: dict[str, Any]) -> Any:
        return self._ck.Producer(config)

    def consumer(self, config: dict[str, Any]) -> Any:
        return self._ck.Consumer(config)

    def admin(self, config: dict[str, Any]) -> Any:
        return self._admin.AdminClient(config)

    def topic_partition(self, topic: str, partition: int, offset: int = -1001) -> Any:
        return self._ck.TopicPartition(topic, partition, offset)

    def new_topic(self, topic: str, num_partitions: int, replication_factor: int,
                  config: dict[str, str] | None = None) -> Any:
        return self._admin.NewTopic(topic, num_partitions=num_partitions, replication_factor=replication_factor,
                                    config=config or {})

    def is_topic_exists_error(self, exc: BaseException) -> bool:
        err = exc.args[0] if getattr(exc, "args", None) else None
        return hasattr(err, "code") and err.code() == self._ck.KafkaError.TOPIC_ALREADY_EXISTS


def produce(producer: Any, topic: str, key: str, value: bytes, headers: Headers,
            on_delivery: Callable[[Any, Any], None]) -> None:
    """produce() with back-pressure: when the local queue is full, serve delivery reports and retry."""
    for _ in range(100):
        try:
            producer.produce(topic, value=value, key=key.encode("utf-8"), headers=headers, on_delivery=on_delivery)
            return
        except BufferError:
            producer.poll(0.1)
    raise DeliveryError(f"local producer queue stayed full while producing to {topic}")


def produce_and_wait(producer: Any, topic: str, key: str, value: bytes, headers: Headers,
                     timeout_s: float) -> tuple[int, int]:
    """Produce one message and block until the broker acknowledges it. Returns (partition, offset)."""
    outcome: dict[str, Any] = {}

    def on_delivery(err: Any, msg: Any) -> None:
        outcome["err"] = err
        outcome["msg"] = msg

    produce(producer, topic, key, value, headers, on_delivery)
    deadline = time.monotonic() + timeout_s
    while "err" not in outcome and time.monotonic() < deadline:
        producer.flush(min(1.0, max(0.0, deadline - time.monotonic())))
    if "err" not in outcome:
        raise DeliveryError(f"no acknowledgement from {topic} within {timeout_s:.0f} s")
    if outcome["err"] is not None:
        raise DeliveryError(f"produce to {topic} failed: {outcome['err']}")
    return outcome["msg"].partition(), outcome["msg"].offset()


def partitions_of(client: Any, topic: str, timeout_s: float = 10.0) -> list[int]:
    """Partition ids of a topic, failing fast when the broker is down or the topic does not exist."""
    try:
        md = client.list_topics(topic, timeout=timeout_s)
    except Exception as exc:  # KafkaException from librdkafka: broker unreachable within the timeout
        raise KafkaUnavailable(f"cannot read metadata for topic {topic}: {exc}") from exc
    tmd = md.topics.get(topic)
    if tmd is None or getattr(tmd, "error", None) is not None or not tmd.partitions:
        reason = getattr(tmd, "error", None) if tmd is not None else "not found"
        raise KafkaUnavailable(f"topic {topic} is not available ({reason}); create it with `python -m evalh topics`")
    return sorted(tmd.partitions)


def _is_retriable(exc: Exception) -> bool:
    """True for errors the broker reports while a new topic's partition leaders are still being elected."""
    err = exc.args[0] if exc.args else None
    retriable = getattr(err, "retriable", None)
    return bool(retriable()) if callable(retriable) else False


def watermark_offsets(client: Any, tp: Any, timeout_s: float = 10.0) -> tuple[int, int]:
    """Low and high watermarks of one partition, retrying while the partition has no leader yet.

    Right after a topic is created the broker can answer NOT_LEADER_FOR_PARTITION or
    LEADER_NOT_AVAILABLE for a moment; those are retriable, so wait and ask again until timeout_s.
    """
    deadline = time.monotonic() + timeout_s
    delay = 0.1
    while True:
        try:
            return client.get_watermark_offsets(tp, timeout=timeout_s, cached=False)
        except Exception as exc:  # KafkaException from librdkafka
            if not _is_retriable(exc) or time.monotonic() + delay > deadline:
                raise
            time.sleep(delay)
            delay = min(delay * 2, 1.0)


def ensure_topics(settings: KafkaSettings, factory: ClientFactory, timeout_s: float = 30.0) -> list[str]:
    """Create the four topics; existing ones are left alone. Returns one status line per topic."""
    admin = factory.admin(settings.admin_config())
    configs = settings.topic_configs()
    wanted = [factory.new_topic(name, n, settings.replication_factor, configs.get(name))
              for name, n in settings.topic_partitions().items()]
    futures = admin.create_topics(wanted, operation_timeout=timeout_s, request_timeout=timeout_s)
    lines = []
    for name, fut in futures.items():
        try:
            fut.result(timeout=timeout_s)
            lines.append(f"created {name} ({settings.topic_partitions()[name]} partitions)")
        except Exception as exc:
            if factory.is_topic_exists_error(exc):
                lines.append(f"exists  {name}")
            else:
                raise KafkaUnavailable(f"could not create topic {name}: {exc}") from exc
    return lines
