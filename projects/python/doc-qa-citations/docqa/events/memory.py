# Author: Animesh Kumar Dubey

"""An in-memory stand-in for a Kafka cluster, for tests and the offline demo.

``FakeProducer`` and ``FakeConsumer`` implement the subset of ``confluent_kafka.Producer``
and ``confluent_kafka.Consumer`` that this project calls, with the same method names,
argument names and return shapes:

* records are appended to partitioned logs; the partition is ``crc32(key) % partitions``,
  the same hash family as librdkafka's default ``consistent_random`` partitioner, so all
  records with one key keep their order in one partition;
* delivery callbacks run from ``poll()`` or ``flush()``, as in librdkafka;
* consumer groups keep committed offsets per partition; ``commit(message=m)`` stores
  ``m.offset() + 1``; a new consumer in the same group resumes from the committed
  offset, so anything polled but not committed is delivered again;
* ``available = False`` simulates a broker that is down: deliveries fail with a
  message timeout error.

It is not a broker: one consumer per group receives every partition (no rebalancing
between members), and there is no replication, retention or transactions.
"""

from __future__ import annotations

import threading
import time
import zlib
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

MSG_TIMED_OUT = -192  # librdkafka RD_KAFKA_RESP_ERR__MSG_TIMED_OUT
PARTITION_EOF = -191  # librdkafka RD_KAFKA_RESP_ERR__PARTITION_EOF


class FakeKafkaError:
    _NAMES = {MSG_TIMED_OUT: "_MSG_TIMED_OUT", PARTITION_EOF: "_PARTITION_EOF"}

    def __init__(self, code: int, reason: str = "", fatal: bool = False,
                 retriable: bool = False) -> None:
        self._code, self._reason, self._fatal, self._retriable = code, reason, fatal, retriable

    def code(self) -> int:
        return self._code

    def name(self) -> str:
        return self._NAMES.get(self._code, str(self._code))

    def str(self) -> str:
        return self._reason or self.name()

    def fatal(self) -> bool:
        return self._fatal

    def retriable(self) -> bool:
        return self._retriable

    def __str__(self) -> str:
        return f"KafkaError{{code={self.name()},str=\"{self.str()}\"}}"


class FakeMessage:
    def __init__(self, topic: str, partition: int, offset: int, key: bytes | None,
                 value: bytes | None, headers: list[tuple[str, bytes]] | None,
                 error: FakeKafkaError | None = None, timestamp_ms: int = 0) -> None:
        self._topic, self._partition, self._offset = topic, partition, offset
        self._key, self._value, self._headers = key, value, headers
        self._error, self._timestamp = error, timestamp_ms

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

    def headers(self) -> list[tuple[str, bytes]] | None:
        return list(self._headers) if self._headers else None

    def error(self) -> FakeKafkaError | None:
        return self._error

    def timestamp(self) -> tuple[int, int]:
        return (1, self._timestamp)  # TIMESTAMP_CREATE_TIME

    def __repr__(self) -> str:
        return f"FakeMessage({self._topic}[{self._partition}]@{self._offset}, key={self._key!r})"


@dataclass(frozen=True)
class FakeTopicPartition:
    topic: str
    partition: int
    offset: int = -1001


def _to_bytes(value: str | bytes | None) -> bytes | None:
    return value.encode("utf-8") if isinstance(value, str) else value


def _norm_headers(headers: Any) -> list[tuple[str, bytes]] | None:
    if not headers:
        return None
    items = headers.items() if isinstance(headers, dict) else headers
    return [(str(k), _to_bytes(v) if v is not None else b"") for k, v in items]


class InMemoryBroker:
    def __init__(self, default_partitions: int = 3) -> None:
        self.default_partitions = default_partitions
        self.available = True
        self._lock = threading.RLock()
        self._logs: dict[str, list[list[FakeMessage]]] = {}
        self._committed: dict[tuple[str, str, int], int] = {}

    # topics and records ---------------------------------------------------------------

    def create_topic(self, name: str, partitions: int | None = None) -> None:
        with self._lock:
            self._logs.setdefault(name, [[] for _ in range(partitions or
                                                            self.default_partitions)])

    def partitions(self, topic: str) -> int:
        self.create_topic(topic)
        return len(self._logs[topic])

    def partition_for(self, topic: str, key: bytes | None) -> int:
        n = self.partitions(topic)
        return zlib.crc32(key) % n if key is not None else 0

    def append(self, topic: str, key: bytes | None, value: bytes | None,
               headers: list[tuple[str, bytes]] | None, partition: int = -1) -> FakeMessage:
        with self._lock:
            if partition < 0:
                partition = self.partition_for(topic, key)
            log = self._logs[topic][partition]
            msg = FakeMessage(topic, partition, len(log), key, value, headers,
                              timestamp_ms=int(time.time() * 1000))
            log.append(msg)
            return msg

    def records(self, topic: str) -> list[FakeMessage]:
        """Every record of a topic, partition by partition, in offset order."""
        with self._lock:
            return [m for log in self._logs.get(topic, []) for m in log]

    def end_offset(self, topic: str, partition: int) -> int:
        with self._lock:
            return len(self._logs[topic][partition])

    def read(self, topic: str, partition: int, offset: int) -> FakeMessage | None:
        with self._lock:
            log = self._logs[topic][partition]
            return log[offset] if offset < len(log) else None

    # consumer groups ------------------------------------------------------------------

    def committed(self, group: str, topic: str, partition: int) -> int | None:
        with self._lock:
            return self._committed.get((group, topic, partition))

    def commit(self, group: str, topic: str, partition: int, offset: int) -> None:
        with self._lock:
            self._committed[(group, topic, partition)] = offset

    # clients --------------------------------------------------------------------------

    def producer(self, max_buffer: int = 100000) -> FakeProducer:
        return FakeProducer(self, max_buffer)

    def consumer(self, group_id: str) -> FakeConsumer:
        return FakeConsumer(self, group_id)


DeliveryCallback = Callable[[Any, FakeMessage], None]


class FakeProducer:
    """Same calls as confluent_kafka.Producer: produce, poll, flush, len, purge."""

    def __init__(self, broker: InMemoryBroker, max_buffer: int = 100000) -> None:
        self.broker = broker
        self.max_buffer = max_buffer
        self._lock = threading.Lock()
        self._pending: list[tuple[str, bytes | None, bytes | None, Any, int,
                                  DeliveryCallback | None]] = []
        self.produce_calls: list[dict[str, Any]] = []

    def produce(self, topic: str, value: str | bytes | None = None,
                key: str | bytes | None = None, partition: int = -1,
                on_delivery: DeliveryCallback | None = None, timestamp: int = 0,
                headers: Any = None, callback: DeliveryCallback | None = None) -> None:
        with self._lock:
            if len(self._pending) >= self.max_buffer:
                raise BufferError("Local: Queue full")
            record = (topic, _to_bytes(key), _to_bytes(value), _norm_headers(headers), partition,
                      on_delivery or callback)
            self._pending.append(record)
            self.produce_calls.append({"topic": topic, "key": record[1], "value": record[2],
                                       "headers": record[3]})

    def poll(self, timeout: float = -1) -> int:
        with self._lock:
            pending, self._pending = self._pending, []
        for topic, key, value, headers, partition, cb in pending:
            if self.broker.available:
                self.broker.create_topic(topic)
                msg = self.broker.append(topic, key, value, headers, partition)
                err = None
            else:
                msg = FakeMessage(topic, -1, -1001, key, value, headers)
                err = FakeKafkaError(MSG_TIMED_OUT, "Local: Message timed out")
            if cb is not None:
                cb(err, msg)
        return len(pending)

    def flush(self, timeout: float = -1) -> int:
        self.poll(0)
        return len(self)

    def purge(self, in_queue: bool = True, in_flight: bool = True,
              blocking: bool = True) -> None:
        with self._lock:
            self._pending.clear()

    def __len__(self) -> int:
        with self._lock:
            return len(self._pending)


class FakeConsumer:
    """Same calls as confluent_kafka.Consumer: subscribe, poll, commit, seek, assignment,
    position, get_watermark_offsets, close."""

    def __init__(self, broker: InMemoryBroker, group_id: str) -> None:
        self.broker = broker
        self.group_id = group_id
        self._positions: dict[tuple[str, int], int] = {}
        self._order: list[tuple[str, int]] = []
        self._next = 0
        self._errors: list[FakeKafkaError] = []
        self.commits: list[tuple[str, int, int]] = []
        self.closed = False
        self.fail_next_commits = 0

    def subscribe(self, topics: list[str], on_assign: Any = None, on_revoke: Any = None,
                  on_lost: Any = None) -> None:
        assigned = []
        for topic in topics:
            for p in range(self.broker.partitions(topic)):
                committed = self.broker.committed(self.group_id, topic, p)
                self._positions[(topic, p)] = committed if committed is not None else 0
                self._order.append((topic, p))
                assigned.append(FakeTopicPartition(topic, p))
        if on_assign is not None:
            on_assign(self, assigned)

    def push_error(self, error: FakeKafkaError) -> None:
        """The next poll returns a message whose error() is set, as librdkafka does."""
        self._errors.append(error)

    def poll(self, timeout: float = -1) -> FakeMessage | None:
        if self.closed:
            raise RuntimeError("Consumer closed")
        if self._errors:
            return FakeMessage("", -1, -1, None, None, None, error=self._errors.pop(0))
        for i in range(len(self._order)):  # round robin over partitions
            tp = self._order[(self._next + i) % len(self._order)]
            msg = self.broker.read(tp[0], tp[1], self._positions[tp])
            if msg is not None:
                self._positions[tp] += 1
                self._next = (self._next + i + 1) % len(self._order)
                return msg
        if timeout and timeout > 0:
            time.sleep(min(timeout, 0.002))
        return None

    def commit(self, message: FakeMessage | None = None, offsets: Any = None,
               asynchronous: bool = True) -> list[FakeTopicPartition] | None:
        if self.fail_next_commits > 0:
            self.fail_next_commits -= 1
            raise RuntimeError("commit failed: rebalance in progress")
        if message is None:
            raise ValueError("this fake only supports commit(message=...)")
        offset = message.offset() + 1
        self.broker.commit(self.group_id, message.topic(), message.partition(), offset)
        self.commits.append((message.topic(), message.partition(), offset))
        tp = FakeTopicPartition(message.topic(), message.partition(), offset)
        return None if asynchronous else [tp]

    def seek(self, partition: Any) -> None:
        self._positions[(partition.topic, partition.partition)] = partition.offset

    def assignment(self) -> list[FakeTopicPartition]:
        return [FakeTopicPartition(t, p) for t, p in self._order]

    def position(self, partitions: list[FakeTopicPartition]) -> list[FakeTopicPartition]:
        return [FakeTopicPartition(tp.topic, tp.partition,
                                   self._positions.get((tp.topic, tp.partition), -1001))
                for tp in partitions]

    def get_watermark_offsets(self, partition: FakeTopicPartition, timeout: float = -1,
                              cached: bool = False) -> tuple[int, int]:
        return 0, self.broker.end_offset(partition.topic, partition.partition)

    def close(self) -> None:
        self.closed = True
