# Author: Animesh Kumar Dubey

"""Small stand-ins for confluent_kafka.Producer, Consumer, Message and KafkaError with
the same method names, argument names and return shapes that this project calls.
Partitioning uses crc32(key) % partitions, so equal keys share a partition."""

from __future__ import annotations

import threading
import time
import zlib
from typing import Any

PARTITION_EOF = -191
MSG_TIMED_OUT = -192
MSG_SIZE_TOO_LARGE = 10


class FakeKafkaError:
    def __init__(self, code: int, reason: str = "", fatal: bool = False) -> None:
        self._code, self._reason, self._fatal = code, reason, fatal

    def code(self) -> int:
        return self._code

    def fatal(self) -> bool:
        return self._fatal

    def __str__(self) -> str:
        return f"KafkaError(code={self._code}, {self._reason})"


class FakeKafkaException(Exception):
    """args[0] is the KafkaError, as in confluent_kafka.KafkaException."""


class FakeMessage:
    def __init__(self, topic: str, partition: int, offset: int, key: bytes | None,
                 value: bytes | None, headers: list[tuple[str, bytes]] | None = None,
                 error: FakeKafkaError | None = None) -> None:
        self._topic, self._partition, self._offset = topic, partition, offset
        self._key, self._value, self._headers, self._error = key, value, headers, error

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
        return self._headers

    def error(self) -> FakeKafkaError | None:
        return self._error

    def timestamp(self) -> tuple[int, int]:
        return (1, 1_700_000_000_000)


class FakeProducer:
    """mode: "ok", "buffer_full" (produce raises BufferError) or "down" (delivery fails).
    A value over ``max_bytes`` is refused at once, like librdkafka's message.max.bytes."""

    def __init__(self, partitions: int = 6, mode: str = "ok",
                 max_bytes: int = 1_000_000) -> None:
        self.max_bytes = max_bytes
        self.partitions = partitions
        self.mode = mode
        self.messages: list[FakeMessage] = []
        self._pending: list[tuple[Any, FakeMessage]] = []
        self._offsets: dict[tuple[str, int], int] = {}
        self._lock = threading.Lock()

    def produce(self, topic: str, value: bytes | None = None, key: bytes | None = None,
                headers: list[tuple[str, bytes]] | None = None, on_delivery: Any = None,
                **_: Any) -> None:
        if self.mode == "buffer_full":
            raise BufferError("Local: Queue full")
        if len(value or b"") > self.max_bytes:
            raise FakeKafkaException(FakeKafkaError(MSG_SIZE_TOO_LARGE, "Message too large"))
        partition = zlib.crc32(key or b"") % self.partitions
        offset = self._offsets.get((topic, partition), 0)
        self._offsets[(topic, partition)] = offset + 1
        msg = FakeMessage(topic, partition, offset, key, value, list(headers or []))
        with self._lock:
            self._pending.append((on_delivery, msg))

    def poll(self, timeout: float = 0) -> int:
        """Serve delivery callbacks; like librdkafka, wait up to ``timeout`` when idle."""
        served = 0
        while True:
            with self._lock:
                if not self._pending:
                    break
                callback, msg = self._pending.pop(0)
            if self.mode == "down":
                err = FakeKafkaError(MSG_TIMED_OUT, "Message timed out")
            else:
                err = None
                self.messages.append(msg)
            if callback:
                callback(err, msg)
            served += 1
        if not served and timeout and timeout > 0:
            time.sleep(min(timeout, 0.05))
        return served

    def flush(self, timeout: float = -1) -> int:
        self.poll(0)
        return 0

    def __len__(self) -> int:
        return len(self._pending)

    def on(self, topic: str) -> list[FakeMessage]:
        return [m for m in self.messages if m.topic() == topic]


class FakeConsumer:
    """Hands out the given messages in batches; records commits."""

    def __init__(self, messages: list[FakeMessage]) -> None:
        self._queue = list(messages)
        self.commits: list[list[Any]] = []
        self.closed = False
        self.subscribed: list[str] = []

    def subscribe(self, topics: list[str], on_assign: Any = None, on_revoke: Any = None) -> None:
        self.subscribed = topics

    def consume(self, num_messages: int = 1, timeout: float = -1) -> list[FakeMessage]:
        batch, self._queue = self._queue[:num_messages], self._queue[num_messages:]
        return batch

    def commit(self, offsets: list[Any] | None = None, asynchronous: bool = True) -> list[Any]:
        self.commits.append(list(offsets or []))
        return list(offsets or [])

    def assignment(self) -> list[Any]:
        return []

    def close(self) -> None:
        self.closed = True
