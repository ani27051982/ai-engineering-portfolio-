# Author: Animesh Kumar Dubey

"""In-memory stand-ins for confluent_kafka's Producer, Consumer and Message.

They implement only the calls the publisher and workers make, with the same semantics
for keys, partitions, headers, delivery callbacks and committed offsets, so the worker
logic (retries, dead-lettering, commit ordering, debouncing) is tested without a broker.
"""

from __future__ import annotations

import zlib
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any

from confluent_kafka import TopicPartition


@dataclass
class FakeMessage:
    _topic: str
    _partition: int
    _offset: int
    _key: bytes | None
    _value: bytes | None
    _headers: list[tuple[str, bytes]] = field(default_factory=list)

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def key(self) -> bytes | None:
        return self._key

    def value(self) -> bytes | None:
        return self._value

    def headers(self) -> list[tuple[str, bytes]]:
        return list(self._headers)

    def error(self) -> None:
        return None


class InMemoryBroker:
    def __init__(self, partitions: int = 3) -> None:
        self.partitions = partitions
        self.logs: dict[tuple[str, int], list[FakeMessage]] = defaultdict(list)
        self.committed: dict[tuple[str, str, int], int] = {}  # (group, topic, partition) -> next offset

    def partition_for(self, key: bytes | None) -> int:
        return zlib.crc32(key or b"") % self.partitions

    def append(
        self, topic: str, key: bytes | None, value: bytes | None, headers: list[tuple[str, bytes]] | None
    ) -> FakeMessage:
        partition = self.partition_for(key)
        log = self.logs[(topic, partition)]
        msg = FakeMessage(topic, partition, len(log), key, value, list(headers or []))
        log.append(msg)
        return msg

    def messages(self, topic: str) -> list[FakeMessage]:
        out = [m for (t, _), log in self.logs.items() if t == topic for m in log]
        return sorted(out, key=lambda m: (m.partition(), m.offset()))


class FakeProducer:
    def __init__(self, broker: InMemoryBroker, fail: bool = False) -> None:
        self.broker = broker
        self.fail = fail
        self._pending: list[tuple[Any, Any, Any]] = []

    def produce(
        self,
        topic: str,
        key: bytes | None = None,
        value: bytes | None = None,
        headers: list[tuple[str, bytes]] | None = None,
        on_delivery: Any = None,
    ) -> None:
        if self.fail:
            self._pending.append((on_delivery, "simulated broker failure", None))
            return
        msg = self.broker.append(topic, key, value, headers)
        self._pending.append((on_delivery, None, msg))

    def poll(self, timeout: float = 0) -> int:
        pending, self._pending = self._pending, []
        for callback, err, msg in pending:
            if callback:
                callback(err, msg)
        return len(pending)

    def flush(self, timeout: float = 0) -> int:
        self.poll(0)
        return 0


class FakeConsumer:
    """One member of a consumer group that owns every partition of its topics."""

    def __init__(self, broker: InMemoryBroker, group_id: str) -> None:
        self.broker = broker
        self.group_id = group_id
        self.topics: list[str] = []
        self.position: dict[tuple[str, int], int] = {}
        self.closed = False
        self.paused: set[tuple[str, int]] = set()
        self.commits: list[tuple[str, int, int]] = []

    def subscribe(self, topics: list[str]) -> None:
        self.topics = list(topics)
        for topic in self.topics:
            for p in range(self.broker.partitions):
                self.position[(topic, p)] = self.broker.committed.get((self.group_id, topic, p), 0)

    def poll(self, timeout: float = 0) -> FakeMessage | None:
        for (topic, partition), pos in sorted(self.position.items()):
            log = self.broker.logs.get((topic, partition), [])
            if pos < len(log) and (topic, partition) not in self.paused:
                self.position[(topic, partition)] = pos + 1
                return log[pos]
        return None

    def assignment(self) -> list[TopicPartition]:
        return [TopicPartition(topic, partition) for topic, partition in sorted(self.position)]

    def pause(self, partitions: list[TopicPartition]) -> None:
        self.paused |= {(p.topic, p.partition) for p in partitions}

    def resume(self, partitions: list[TopicPartition]) -> None:
        self.paused -= {(p.topic, p.partition) for p in partitions}

    def seek(self, partition: TopicPartition) -> None:
        self.position[(partition.topic, partition.partition)] = partition.offset

    def commit(self, message: FakeMessage | None = None, asynchronous: bool = True) -> None:
        if message is None:
            return
        key = (self.group_id, message.topic(), message.partition())
        self.broker.committed[key] = max(self.broker.committed.get(key, 0), message.offset() + 1)
        self.commits.append((message.topic(), message.partition(), message.offset()))

    def close(self) -> None:
        self.closed = True

    def lag(self) -> int:
        total = 0
        for topic, partition in self.position:
            committed = self.broker.committed.get((self.group_id, topic, partition), 0)
            total += len(self.broker.logs.get((topic, partition), [])) - committed
        return total
