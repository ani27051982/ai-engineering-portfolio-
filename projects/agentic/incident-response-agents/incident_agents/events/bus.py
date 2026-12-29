# Author: Animesh Kumar Dubey

"""Events: JSON Schema checked records, an in-memory bus and the Kafka producer and consumer.

Topics (with ``KAFKA_TOPIC_PREFIX``, default ``ops.``):

    alert.fired          key = service       consumed by the worker group ops-agents
    alert.fired.dlt      key = original key  records that could not be processed, with error headers
    incident.updated     key = incident id   produced at every status change
    action.requested     key = incident id   an action passed policy and waits for a human
    action.executed      key = incident id   the outcome of an action

Every value is JSON validated against ``schemas/<event type>.v1.json`` when produced (a bad event is
a bug and never leaves the process) and when consumed (a bad record is poison and goes to the DLT).
Headers carry ``event-type``, ``schema-version``, ``content-type``, ``producer`` and
``correlation-id``.
"""

from __future__ import annotations

import json
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from jsonschema import Draft202012Validator

from ..config import Settings, kafka_client_config

EVENT_TYPES = ("alert.fired", "incident.updated", "action.requested", "action.executed")
SCHEMA_VERSION = "1"


class SchemaError(ValueError):
    pass


class PoisonRecord(ValueError):
    """A consumed record that can never be processed (not JSON, unknown type, schema violation)."""


class Schemas:
    def __init__(self, directory: Path) -> None:
        self.validators: dict[str, Draft202012Validator] = {}
        for event_type in EVENT_TYPES:
            path = directory / f"{event_type}.v{SCHEMA_VERSION}.json"
            schema = json.loads(path.read_text(encoding="utf-8"))
            Draft202012Validator.check_schema(schema)
            self.validators[event_type] = Draft202012Validator(schema)

    def validate(self, event_type: str, value: dict[str, Any]) -> None:
        validator = self.validators.get(event_type)
        if validator is None:
            raise SchemaError(f"unknown event type {event_type!r}")
        errors = sorted(validator.iter_errors(value), key=lambda e: list(e.path))
        if errors:
            e = errors[0]
            raise SchemaError(f"{event_type}: {'/'.join(map(str, e.path)) or 'value'}: {e.message}")


@dataclass
class Record:
    topic: str
    key: bytes
    value: bytes
    headers: list[tuple[str, bytes]] = field(default_factory=list)
    partition: int = 0
    offset: int = 0


def envelope(event_type: str, payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "event_id": uuid.uuid4().hex,
        "event_type": event_type,
        "occurred_at": datetime.now(UTC).isoformat(),
        **payload,
    }


def encode(
    settings: Settings,
    schemas: Schemas,
    event_type: str,
    key: str,
    value: dict[str, Any],
    correlation_id: str | None = None,
    producer: str = "incident-agents",
) -> Record:
    schemas.validate(event_type, value)
    headers = [
        ("event-type", event_type.encode()),
        ("schema-version", SCHEMA_VERSION.encode()),
        ("content-type", b"application/json"),
        ("producer", producer.encode()),
    ]
    if correlation_id:
        headers.append(("correlation-id", correlation_id.encode()))
    return Record(
        settings.topic(event_type),
        key.encode(),
        json.dumps(value, separators=(",", ":"), default=str).encode(),
        headers,
    )


def header(headers: list[tuple[str, bytes]] | None, name: str) -> str | None:
    for k, v in headers or []:
        if k == name:
            return v.decode(errors="replace") if isinstance(v, bytes) else v
    return None


def decode(
    schemas: Schemas,
    value: bytes | None,
    headers: list[tuple[str, bytes]] | None,
    expected_type: str,
) -> dict[str, Any]:
    if value is None:
        raise PoisonRecord("record has no value")
    version = header(headers, "schema-version")
    if version is not None and version != SCHEMA_VERSION:
        raise PoisonRecord(f"unsupported schema-version {version}")
    try:
        data = json.loads(value)
    except (ValueError, RecursionError) as exc:  # not UTF-8, not JSON, too deep or too long
        raise PoisonRecord(f"value is not JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise PoisonRecord("value is not a JSON object")
    if data.get("event_type") != expected_type:
        raise PoisonRecord(f"event_type {data.get('event_type')!r}, expected {expected_type!r}")
    try:
        schemas.validate(expected_type, data)
    except SchemaError as exc:
        raise PoisonRecord(str(exc)) from exc
    return data


class Publisher(Protocol):
    def publish(
        self,
        event_type: str,
        key: str,
        payload: dict[str, Any],
        correlation_id: str | None = None,
        wait: bool = False,
    ) -> None: ...

    def produce_raw(self, record: Record, wait: bool = True) -> None: ...

    def flush(self, timeout: float = 5.0) -> int: ...

    def stats(self) -> dict[str, int]: ...


class MemoryBus:
    """Topics as lists; consumers read them with offsets. For the offline default and the tests."""

    def __init__(self, settings: Settings, schemas: Schemas) -> None:
        self.settings = settings
        self.schemas = schemas
        self.topics: dict[str, list[Record]] = {}
        self._lock = threading.Lock()
        self.counters = {"published": 0, "failed": 0}

    def publish(
        self,
        event_type: str,
        key: str,
        payload: dict[str, Any],
        correlation_id: str | None = None,
        wait: bool = False,
    ) -> None:
        record = encode(
            self.settings,
            self.schemas,
            event_type,
            key,
            envelope(event_type, payload),
            correlation_id,
        )
        self.produce_raw(record)

    def produce_raw(self, record: Record, wait: bool = True) -> None:
        with self._lock:
            log = self.topics.setdefault(record.topic, [])
            record.offset = len(log)
            log.append(record)
            self.counters["published"] += 1

    def flush(self, timeout: float = 5.0) -> int:
        return 0

    def stats(self) -> dict[str, int]:
        return dict(self.counters)

    def records(self, event_type_or_topic: str) -> list[Record]:
        topic = (
            self.settings.topic(event_type_or_topic)
            if event_type_or_topic in EVENT_TYPES
            else event_type_or_topic
        )
        return list(self.topics.get(topic, []))

    def values(self, event_type: str) -> list[dict[str, Any]]:
        return [json.loads(r.value) for r in self.records(event_type)]


class MemoryMessage:
    """Implements the parts of confluent_kafka.Message the worker uses."""

    def __init__(self, record: Record, error: Any = None) -> None:
        self._r = record
        self._error = error

    def topic(self) -> str:
        return self._r.topic

    def partition(self) -> int:
        return self._r.partition

    def offset(self) -> int:
        return self._r.offset

    def key(self) -> bytes:
        return self._r.key

    def value(self) -> bytes:
        return self._r.value

    def headers(self) -> list[tuple[str, bytes]]:
        return self._r.headers

    def timestamp(self) -> tuple[int, int]:
        return (1, 0)

    def error(self) -> Any:
        return self._error


class MemoryConsumer:
    """A single-member consumer group over a MemoryBus topic, with committed offsets."""

    def __init__(self, bus: MemoryBus, topic: str) -> None:
        self.bus = bus
        self.topic = topic
        self.position = 0
        self.committed = 0
        self.closed = False

    def poll(self, timeout: float = 0.0) -> MemoryMessage | None:
        records = self.bus.topics.get(self.topic, [])
        if self.position >= len(records):
            return None
        record = records[self.position]
        self.position += 1
        return MemoryMessage(record)

    def commit(self, message: MemoryMessage | None = None, asynchronous: bool = True) -> None:
        if message is not None:
            self.committed = message.offset() + 1

    def rewind_to_committed(self) -> None:
        """What a restarted consumer does: continue from the committed offset."""
        self.position = self.committed

    def close(self) -> None:
        self.closed = True


class KafkaPublisher:
    """Idempotent producer (acks=all). ``wait=True`` blocks until the broker acknowledged."""

    def __init__(
        self,
        settings: Settings,
        schemas: Schemas,
        client_id: str = "incident-agents",
        producer: Any = None,
    ) -> None:
        self.settings = settings
        self.schemas = schemas
        if producer is None:
            from confluent_kafka import Producer

            producer = Producer(producer_config(settings, client_id))
        self.producer = producer
        self.counters = {"published": 0, "delivered": 0, "failed": 0}
        self._lock = threading.Lock()

    def _on_delivery(self, err: Any, msg: Any) -> None:
        with self._lock:
            self.counters["failed" if err else "delivered"] += 1

    def publish(
        self,
        event_type: str,
        key: str,
        payload: dict[str, Any],
        correlation_id: str | None = None,
        wait: bool = False,
    ) -> None:
        record = encode(
            self.settings,
            self.schemas,
            event_type,
            key,
            envelope(event_type, payload),
            correlation_id,
        )
        self.produce_raw(record, wait=wait)

    def produce_raw(self, record: Record, wait: bool = True) -> None:
        result: dict[str, Any] = {}

        def callback(err: Any, msg: Any) -> None:
            self._on_delivery(err, msg)
            result["err"] = err

        self.producer.produce(
            record.topic,
            key=record.key,
            value=record.value,
            headers=record.headers,
            on_delivery=callback,
        )
        with self._lock:
            self.counters["published"] += 1
        self.producer.poll(0)
        if wait:
            # until this record is settled (not the whole queue): message.timeout.ms ends the wait
            deadline = time.monotonic() + 12.0
            while "err" not in result and time.monotonic() < deadline:
                self.producer.poll(0.05)
            if result.get("err", "timeout") is not None:
                raise RuntimeError(
                    f"Kafka did not acknowledge {record.topic}: {result.get('err', 'timeout')}"
                )

    def flush(self, timeout: float = 5.0) -> int:
        return self.producer.flush(timeout)

    def stats(self) -> dict[str, int]:
        with self._lock:
            return dict(self.counters)


def producer_config(settings: Settings, client_id: str) -> dict[str, Any]:
    return {
        **kafka_client_config(settings),
        "client.id": client_id,
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 5,
        "message.timeout.ms": 10000,
    }


def consumer_config(
    settings: Settings, client_id: str = "incident-agents-worker", group: str | None = None
) -> dict[str, Any]:
    return {
        **kafka_client_config(settings),
        "client.id": client_id,
        "group.id": group or settings.kafka_group,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        # between two polls the worker may run one new alert and one unfinished run, each up to
        # MAX_WALL_CLOCK_S (5 minutes) plus the model call that is under way when that is over
        "max.poll.interval.ms": 900000,
        "session.timeout.ms": 10000,
    }


def make_publisher(settings: Settings, schemas: Schemas) -> Publisher:
    if settings.kafka_bootstrap_servers:
        return KafkaPublisher(settings, schemas)
    return MemoryBus(settings, schemas)
