# Author: Animesh Kumar Dubey

"""In-memory stand-in for a Kafka cluster, with the same client surface as confluent-kafka.

Used by the `memory` transport (coordinator and workers in one process, no broker) and by the unit
tests, which inject it where the real Producer, Consumer and AdminClient would be. It models what the
coordinator and workers rely on: partitions chosen by key hash, per-partition order, consumer groups
with committed offsets, rebalancing when a member joins or leaves (eager: every member restarts from
the committed offsets, so uncommitted work is redelivered), manual assignment for readers, watermarks,
and delivery callbacks. Test hooks inject failed deliveries and duplicated writes.

It is not a Kafka implementation: no replication, retention, transactions or timing behaviour.
"""

from __future__ import annotations

import itertools
import threading
import time
import zlib
from collections.abc import Callable, Iterable
from concurrent.futures import Future
from dataclasses import dataclass, field
from typing import Any

OFFSET_BEGINNING = -2
OFFSET_END = -1
OFFSET_INVALID = -1001


class MemoryKafkaError:
    """Shaped like confluent_kafka.KafkaError: code(), name(), str()."""

    def __init__(self, code: int, name: str, text: str):
        self._code, self._name, self._text = code, name, text

    def code(self) -> int:
        return self._code

    def name(self) -> str:
        return self._name

    def str(self) -> str:
        return self._text

    def __str__(self) -> str:
        return f"KafkaError{{code={self._name},val={self._code},str=\"{self._text}\"}}"


class MemoryKafkaException(Exception):
    pass


TOPIC_ALREADY_EXISTS = 36
MSG_TIMED_OUT = -192
UNKNOWN_MEMBER = 25


@dataclass
class MemoryTopicPartition:
    topic: str
    partition: int = -1
    offset: int = OFFSET_INVALID
    error: Any = None


@dataclass
class _Record:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None
    headers: list[tuple[str, bytes]] | None
    timestamp_ms: int


class MemoryMessage:
    """Shaped like confluent_kafka.Message."""

    def __init__(self, rec: _Record, error: Any = None):
        self._rec, self._error = rec, error

    def topic(self) -> str:
        return self._rec.topic

    def partition(self) -> int:
        return self._rec.partition

    def offset(self) -> int:
        return self._rec.offset

    def key(self) -> bytes | None:
        return self._rec.key

    def value(self) -> bytes | None:
        return self._rec.value

    def headers(self) -> list[tuple[str, bytes]] | None:
        return list(self._rec.headers) if self._rec.headers else None

    def error(self) -> Any:
        return self._error

    def timestamp(self) -> tuple[int, int]:
        return (1, self._rec.timestamp_ms)


@dataclass
class _Group:
    members: list[MemoryConsumer] = field(default_factory=list)
    committed: dict[tuple[str, int], int] = field(default_factory=dict)
    generation: int = 0


class _TopicMeta:
    def __init__(self, topic: str, n: int):
        self.topic = topic
        self.partitions = {p: object() for p in range(n)}
        self.error = None


class _ClusterMeta:
    def __init__(self, topics: dict[str, _TopicMeta]):
        self.topics = topics


@dataclass
class _NewTopic:
    topic: str
    num_partitions: int
    replication_factor: int
    config: dict[str, str] = field(default_factory=dict)


class MemoryBus:
    """A whole in-memory cluster. Also acts as the client factory (see kafka_client.ClientFactory)."""

    def __init__(self, partitions: dict[str, int] | None = None, default_partitions: int = 3):
        self._cv = threading.Condition()
        self._topics: dict[str, list[list[_Record]]] = {}
        self._topic_configs: dict[str, dict[str, str]] = {}
        self._groups: dict[str, _Group] = {}
        self._default_partitions = default_partitions
        self._rr = itertools.count()
        self._fail_deliveries = 0
        self._duplicate_writes: set[str] = set()
        self.producer_configs: list[dict[str, Any]] = []
        self.consumer_configs: list[dict[str, Any]] = []
        for name, n in (partitions or {}).items():
            self.create_topic(name, n)

    # ---- factory surface (kafka_client.ClientFactory) ----
    def producer(self, config: dict[str, Any]) -> MemoryProducer:
        self.producer_configs.append(dict(config))
        return MemoryProducer(self, config)

    def consumer(self, config: dict[str, Any]) -> MemoryConsumer:
        if not config.get("group.id"):
            raise MemoryKafkaException("Failed to create consumer: group.id must be set")
        self.consumer_configs.append(dict(config))
        return MemoryConsumer(self, config)

    def admin(self, config: dict[str, Any]) -> MemoryAdmin:
        return MemoryAdmin(self)

    def topic_partition(self, topic: str, partition: int, offset: int = OFFSET_INVALID) -> MemoryTopicPartition:
        return MemoryTopicPartition(topic, partition, offset)

    def new_topic(self, topic: str, num_partitions: int, replication_factor: int,
                  config: dict[str, str] | None = None) -> _NewTopic:
        return _NewTopic(topic, num_partitions, replication_factor, dict(config or {}))

    def is_topic_exists_error(self, exc: BaseException) -> bool:
        err = exc.args[0] if exc.args else None
        return isinstance(err, MemoryKafkaError) and err.code() == TOPIC_ALREADY_EXISTS

    # ---- test hooks ----
    def fail_next_deliveries(self, n: int) -> None:
        """The next n produced messages are not written and their delivery callback gets an error."""
        with self._cv:
            self._fail_deliveries += n

    def duplicate_writes_to(self, topic: str) -> None:
        """Write every message to this topic twice, like a non-idempotent producer retrying a send."""
        with self._cv:
            self._duplicate_writes.add(topic)

    def records(self, topic: str) -> list[MemoryMessage]:
        """Every record of a topic, partition by partition (for assertions and the README example)."""
        with self._cv:
            return [MemoryMessage(r) for part in self._topics.get(topic, []) for r in part]

    def committed(self, group: str) -> dict[tuple[str, int], int]:
        with self._cv:
            return dict(self._groups[group].committed) if group in self._groups else {}

    def topic_config(self, topic: str) -> dict[str, str]:
        return dict(self._topic_configs.get(topic, {}))

    # ---- cluster internals ----
    def create_topic(self, name: str, partitions: int, config: dict[str, str] | None = None) -> bool:
        with self._cv:
            if name in self._topics:
                return False
            self._topics[name] = [[] for _ in range(partitions)]
            self._topic_configs[name] = dict(config or {})
            for group in self._groups.values():
                self._rebalance(group)
            return True

    def _partitions(self, topic: str) -> list[list[_Record]]:
        if topic not in self._topics:  # broker-side auto-create on first produce
            self._topics[topic] = [[] for _ in range(self._default_partitions)]
            for group in self._groups.values():
                self._rebalance(group)
        return self._topics[topic]

    def _append(self, topic: str, key: bytes | None, value: bytes | None,
                headers: list[tuple[str, bytes]] | None) -> _Record | None:
        with self._cv:
            if self._fail_deliveries > 0:
                self._fail_deliveries -= 1
                return None
            parts = self._partitions(topic)
            # librdkafka's default partitioner (consistent_random) hashes the key with CRC32.
            p = zlib.crc32(key) % len(parts) if key is not None else next(self._rr) % len(parts)
            copies = 2 if topic in self._duplicate_writes else 1
            rec = None
            for _ in range(copies):
                rec = _Record(topic, p, len(parts[p]), key, value, headers, int(time.time() * 1000))
                parts[p].append(rec)
            self._cv.notify_all()
            return rec

    def _join(self, group_id: str, member: MemoryConsumer) -> None:
        with self._cv:
            group = self._groups.setdefault(group_id, _Group())
            if member not in group.members:
                group.members.append(member)
            self._rebalance(group)

    def _leave(self, group_id: str, member: MemoryConsumer) -> None:
        with self._cv:
            group = self._groups.get(group_id)
            if group and member in group.members:
                group.members.remove(member)
                member._positions = {}
                self._rebalance(group)

    def _rebalance(self, group: _Group) -> None:
        """Eager range-style assignment; every member restarts from the committed offsets."""
        group.generation += 1
        for m in group.members:
            m._positions = {}
        topics = sorted({t for m in group.members for t in m._subscription})
        for topic in topics:
            if topic not in self._topics:
                continue
            members = [m for m in group.members if topic in m._subscription]
            n = len(self._topics[topic])
            for p in range(n):
                owner = members[p * len(members) // n]
                committed = group.committed.get((topic, p))
                if committed is None:
                    committed = 0 if owner._reset == "earliest" else len(self._topics[topic][p])
                owner._positions[(topic, p)] = committed
        self._cv.notify_all()

    def _next(self, consumer: MemoryConsumer) -> _Record | None:
        for (topic, p), pos in sorted(consumer._positions.items()):
            part = self._topics.get(topic, [])[p] if topic in self._topics else []
            if pos < len(part):
                consumer._positions[(topic, p)] = pos + 1
                return part[pos]
        return None


class MemoryProducer:
    def __init__(self, bus: MemoryBus, config: dict[str, Any]):
        self._bus, self.config = bus, dict(config)
        self._pending: list[tuple[Callable[[Any, Any], None] | None, Any, Any]] = []
        self._lock = threading.Lock()

    def produce(self, topic: str, value: bytes | str | None = None, key: bytes | str | None = None,
                partition: int = -1, callback: Callable[[Any, Any], None] | None = None,
                on_delivery: Callable[[Any, Any], None] | None = None, timestamp: int = 0,
                headers: list[tuple[str, bytes]] | None = None) -> None:
        to_bytes = (lambda v: v.encode("utf-8") if isinstance(v, str) else v)
        rec = self._bus._append(topic, to_bytes(key), to_bytes(value), list(headers) if headers else None)
        cb = on_delivery or callback
        if rec is None:
            err = MemoryKafkaError(MSG_TIMED_OUT, "_MSG_TIMED_OUT", "Local: Message timed out")
            failed = _Record(topic, -1, -1, to_bytes(key), to_bytes(value), headers, 0)
            item = (cb, err, MemoryMessage(failed, err))
        else:
            item = (cb, None, MemoryMessage(rec))
        with self._lock:
            self._pending.append(item)

    def poll(self, timeout: float = -1) -> int:
        with self._lock:
            pending, self._pending = self._pending, []
        for cb, err, msg in pending:
            if cb:
                cb(err, msg)
        return len(pending)

    def flush(self, timeout: float = -1) -> int:
        self.poll(0)
        return 0

    def list_topics(self, topic: str | None = None, timeout: float = -1) -> _ClusterMeta:
        return MemoryAdmin(self._bus).list_topics(topic, timeout)

    def __len__(self) -> int:
        with self._lock:
            return len(self._pending)


class MemoryConsumer:
    def __init__(self, bus: MemoryBus, config: dict[str, Any]):
        self._bus, self.config = bus, dict(config)
        self._group_id: str = config["group.id"]
        self._reset = config.get("auto.offset.reset", "latest")
        self._subscription: list[str] = []
        self._positions: dict[tuple[str, int], int] = {}
        self._manual = False
        self._closed = False

    def subscribe(self, topics: list[str], **_: Any) -> None:
        self._subscription = list(topics)
        self._bus._join(self._group_id, self)

    def assign(self, partitions: Iterable[MemoryTopicPartition]) -> None:
        with self._bus._cv:
            self._manual = True
            for tp in partitions:
                size = len(self._bus._partitions(tp.topic)[tp.partition])
                off = tp.offset
                if off in (OFFSET_BEGINNING, OFFSET_INVALID):
                    off = 0
                elif off == OFFSET_END:
                    off = size
                self._positions[(tp.topic, tp.partition)] = off

    def assignment(self) -> list[MemoryTopicPartition]:
        with self._bus._cv:
            return [MemoryTopicPartition(t, p) for (t, p) in sorted(self._positions)]

    def position(self, partitions: list[MemoryTopicPartition]) -> list[MemoryTopicPartition]:
        with self._bus._cv:
            return [MemoryTopicPartition(tp.topic, tp.partition,
                                         self._positions.get((tp.topic, tp.partition), OFFSET_INVALID))
                    for tp in partitions]

    def get_watermark_offsets(self, partition: MemoryTopicPartition, timeout: float = -1,
                              cached: bool = False) -> tuple[int, int]:
        with self._bus._cv:
            return 0, len(self._bus._partitions(partition.topic)[partition.partition])

    def poll(self, timeout: float = -1) -> MemoryMessage | None:
        if self._closed:
            raise RuntimeError("Consumer closed")
        deadline = time.monotonic() + (timeout if timeout >= 0 else 1e9)
        with self._bus._cv:
            while True:
                rec = self._bus._next(self)
                if rec is not None:
                    return MemoryMessage(rec)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self._bus._cv.wait(min(remaining, 0.05))

    def commit(self, message: MemoryMessage | None = None, offsets: Any = None,
               asynchronous: bool = True) -> list[MemoryTopicPartition] | None:
        if message is None:
            raise MemoryKafkaException("MemoryConsumer.commit needs message=")
        key = (message.topic(), message.partition())
        with self._bus._cv:
            group = self._bus._groups.get(self._group_id)
            if group is None or self not in group.members or key not in self._positions:
                # Like a commit from a member that lost the partition in a rebalance.
                raise MemoryKafkaException(MemoryKafkaError(UNKNOWN_MEMBER, "UNKNOWN_MEMBER_ID",
                                                            "Broker: Unknown member / partition not assigned"))
            group.committed[key] = message.offset() + 1
        return None if asynchronous else [MemoryTopicPartition(key[0], key[1], message.offset() + 1)]

    def list_topics(self, topic: str | None = None, timeout: float = -1) -> _ClusterMeta:
        return MemoryAdmin(self._bus).list_topics(topic, timeout)

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            if self._subscription:
                self._bus._leave(self._group_id, self)


class MemoryAdmin:
    def __init__(self, bus: MemoryBus):
        self._bus = bus

    def create_topics(self, new_topics: list[_NewTopic], **_: Any) -> dict[str, Future]:
        out: dict[str, Future] = {}
        for nt in new_topics:
            fut: Future = Future()
            if self._bus.create_topic(nt.topic, nt.num_partitions, nt.config):
                fut.set_result(None)
            else:
                fut.set_exception(MemoryKafkaException(MemoryKafkaError(
                    TOPIC_ALREADY_EXISTS, "TOPIC_ALREADY_EXISTS", f"Topic '{nt.topic}' already exists.")))
            out[nt.topic] = fut
        return out

    def delete_topics(self, topics: list[str], **_: Any) -> dict[str, Future]:
        out: dict[str, Future] = {}
        with self._bus._cv:
            for name in topics:
                self._bus._topics.pop(name, None)
                fut: Future = Future()
                fut.set_result(None)
                out[name] = fut
        return out

    def list_topics(self, topic: str | None = None, timeout: float = -1) -> _ClusterMeta:
        with self._bus._cv:
            names = [topic] if topic else list(self._bus._topics)
            return _ClusterMeta({t: _TopicMeta(t, len(self._bus._topics[t])) for t in names if t in self._bus._topics})
