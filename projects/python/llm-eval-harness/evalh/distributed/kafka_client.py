# Author: Animesh Kumar Dubey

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


KAFKA_PROTOCOLS = ("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL")
KAFKA_SASL_MECHANISMS = ("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512")
_TRUE, _FALSE = ("1", "true", "yes", "on"), ("0", "false", "no", "off")


class KafkaUnavailable(RuntimeError):
    """The broker could not be reached or a topic is missing; the command exits 3."""


class DeliveryError(RuntimeError):
    """A produced message was not acknowledged by the broker."""


class MessageRefused(DeliveryError):
    """This message can never be written (too large or invalid): sending it again would fail for ever."""


# KafkaError codes that are about the message, not the broker: INVALID_MSG, MSG_SIZE_TOO_LARGE,
# RECORD_LIST_TOO_LARGE, INVALID_RECORD. librdkafka raises the second one at once from produce().
_REFUSED_CODES = (2, 10, 18, 87)


def _refused(err: Any) -> bool:
    code = getattr(err, "code", None)
    return callable(code) and code() in _REFUSED_CODES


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
    # Security for managed brokers (MSK SASL/SCRAM on 9096, Event Hubs and Managed Kafka SASL/PLAIN).
    # PLAINTEXT is the local default. The password never appears in repr() or in an error message.
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: str | None = None
    sasl_username: str | None = None
    sasl_password: str | None = field(default=None, repr=False)
    ssl_ca_location: str | None = None
    # `evalh topics` creates missing topics when true; when false (topics managed elsewhere, such as Event
    # Hubs topics from Terraform) it only checks that they exist.
    create_topics: bool = True

    def validate(self) -> KafkaSettings:
        """Raises ValueError naming the variable when the security settings cannot work."""
        if self.security_protocol not in KAFKA_PROTOCOLS:
            raise ValueError(f"KAFKA_SECURITY_PROTOCOL must be one of {', '.join(KAFKA_PROTOCOLS)}, "
                             f"got {self.security_protocol!r}")
        sasl = self.security_protocol.startswith("SASL_")
        if (sasl or self.sasl_mechanism) and self.sasl_mechanism not in KAFKA_SASL_MECHANISMS:
            raise ValueError(f"KAFKA_SASL_MECHANISM must be one of {', '.join(KAFKA_SASL_MECHANISMS)}"
                             f"{' with ' + self.security_protocol if sasl else ''}, got {self.sasl_mechanism!r}")
        if sasl:
            missing = [name for name, value in (("KAFKA_SASL_USERNAME", self.sasl_username),
                                                ("KAFKA_SASL_PASSWORD", self.sasl_password)) if not value]
            if missing:
                raise ValueError(f"{self.security_protocol} with {self.sasl_mechanism} needs {' and '.join(missing)}")
        if self.ssl_ca_location and self.security_protocol not in ("SSL", "SASL_SSL"):
            raise ValueError("KAFKA_SSL_CA_LOCATION needs KAFKA_SECURITY_PROTOCOL SSL or SASL_SSL")
        if self.replication_factor < 1:
            raise ValueError(f"KAFKA_REPLICATION_FACTOR must be at least 1, got {self.replication_factor}")
        return self

    def connection_config(self) -> dict[str, Any]:
        """bootstrap.servers plus the security settings: the part every producer, consumer and admin client shares."""
        conf: dict[str, Any] = {"bootstrap.servers": self.bootstrap_servers, "security.protocol": self.security_protocol}
        if self.security_protocol.startswith("SASL_"):
            conf.update({"sasl.mechanism": self.sasl_mechanism, "sasl.username": self.sasl_username,
                         "sasl.password": self.sasl_password})
        if self.ssl_ca_location:
            conf["ssl.ca.location"] = self.ssl_ca_location
        return conf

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
            replication_factor=_int(env, "KAFKA_REPLICATION_FACTOR", 1),
            delivery_timeout_s=float(env.get("KAFKA_DELIVERY_TIMEOUT_S", "30")),
            metadata_timeout_s=float(env.get("KAFKA_METADATA_TIMEOUT_S", "10")),
            security_protocol=(env.get("KAFKA_SECURITY_PROTOCOL", "").strip() or "PLAINTEXT").upper(),
            sasl_mechanism=env.get("KAFKA_SASL_MECHANISM", "").strip().upper() or None,
            sasl_username=env.get("KAFKA_SASL_USERNAME", "").strip() or None,
            sasl_password=env.get("KAFKA_SASL_PASSWORD") or None,
            ssl_ca_location=env.get("KAFKA_SSL_CA_LOCATION", "").strip() or None,
            create_topics=_bool(env, "KAFKA_CREATE_TOPICS", True),
        )
        return s.validate()

    def topic_partitions(self) -> dict[str, int]:
        defaults = {self.trials_topic: 6, self.results_topic: 3, self.runs_topic: 3, self.dlq_topic: 1}
        return {**defaults, **self.partitions}

    def topic_configs(self) -> dict[str, dict[str, str]]:
        # Run history is what `evalh trend` reads, so it is kept until deleted. The key is the suite
        # name, so compaction would keep only the latest run per suite: plain deletion policy, no limit.
        return {self.runs_topic: {"retention.ms": "-1"}}

    def producer_config(self, client_id: str) -> dict[str, Any]:
        return {
            **self.connection_config(),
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
            **self.connection_config(),
            "client.id": client_id,
            "group.id": self.worker_group,
            # Offsets are committed by hand, after the result is acknowledged (at-least-once).
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
            # A trial can be many slow model calls and the worker polls only between trials: allow 15 minutes.
            # WorkerOptions.retry_window_s keeps one trial below that with the default timeouts.
            "max.poll.interval.ms": 900_000,
            "partition.assignment.strategy": "cooperative-sticky",
        }

    def reader_consumer_config(self, client_id: str, group_id: str) -> dict[str, Any]:
        """For readers that assign partitions themselves (coordinator, trend) and never commit."""
        return {
            **self.connection_config(),
            "client.id": client_id,
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }

    def admin_config(self) -> dict[str, Any]:
        return {**self.connection_config(), "client.id": f"{self.client_id}-admin"}


def _int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from None


def _bool(env: Mapping[str, str], name: str, default: bool) -> bool:
    raw = env.get(name, "").strip().lower()
    if not raw:
        return default
    if raw not in _TRUE + _FALSE:
        raise ValueError(f"{name} must be true or false, got {raw!r}")
    return raw in _TRUE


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
        except Exception as exc:  # KafkaException from librdkafka, raised before anything was sent
            kind = MessageRefused if exc.args and _refused(exc.args[0]) else DeliveryError
            raise kind(f"produce to {topic} failed: {exc}") from exc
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
        kind = MessageRefused if _refused(outcome["err"]) else DeliveryError
        raise kind(f"produce to {topic} failed: {outcome['err']}")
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
                raise KafkaUnavailable(f"cannot read the offsets of {tp}: {exc}") from exc
            time.sleep(delay)
            delay = min(delay * 2, 1.0)


def ensure_topics(settings: KafkaSettings, factory: ClientFactory, timeout_s: float = 30.0) -> list[str]:
    """Create the four topics; existing ones are left alone. Returns one status line per topic.

    With KAFKA_CREATE_TOPICS=false nothing is created: every topic must already exist (KafkaUnavailable
    otherwise), which is how topics managed by Terraform (Event Hubs) are checked."""
    admin = factory.admin(settings.admin_config())
    if not settings.create_topics:
        return [f"exists  {name} ({len(partitions_of(admin, name, timeout_s))} partitions, not managed here)"
                for name in settings.topic_partitions()]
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
