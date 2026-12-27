# Small stand-ins for confluent_kafka Producer, Consumer, Message and KafkaError with the
# method names and return shapes this project calls; equal keys share a partition.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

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


class FakeMessage:
    def __init__(
        self,
        topic: str,
        partition: int,
        offset: int,
        key: bytes | None,
        value: bytes | None,
        headers: list[tuple[str, bytes]] | None = None,
        error: FakeKafkaError | None = None,
    ) -> None:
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


class FakeProducer:
    """mode "ok" delivers, "down" fails every delivery, "buffer_full" raises on produce. A value
    over ``max_bytes`` is refused as too large, by the client (on produce) or by the broker."""

    def __init__(
        self, partitions: int = 6, mode: str = "ok", max_bytes: int | None = None, refused_by: str = "client"
    ) -> None:
        self.max_bytes, self.refused_by = max_bytes, refused_by
        self.partitions = partitions
        self.mode = mode
        self.messages: list[FakeMessage] = []
        self._pending: list[tuple[Any, FakeMessage]] = []
        self._offsets: dict[tuple[str, int], int] = {}

    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        headers: list[tuple[str, bytes]] | None = None,
        on_delivery: Any = None,
        **_: Any,
    ) -> None:
        if self.mode == "buffer_full":
            raise BufferError("Local: Queue full")
        if self._too_large(value) and self.refused_by == "client":
            raise RuntimeError(FakeKafkaError(MSG_SIZE_TOO_LARGE, "Message size too large"))
        partition = zlib.crc32(key or b"") % self.partitions
        offset = self._offsets.get((topic, partition), 0)
        self._offsets[(topic, partition)] = offset + 1
        self._pending.append((on_delivery, FakeMessage(topic, partition, offset, key, value, list(headers or []))))

    def poll(self, timeout: float = 0) -> int:
        served = 0
        while self._pending:
            callback, msg = self._pending.pop(0)
            err = FakeKafkaError(MSG_TIMED_OUT, "Message timed out") if self.mode == "down" else None
            if self._too_large(msg.value()):
                err = FakeKafkaError(MSG_SIZE_TOO_LARGE, "Message size too large")
            if err is None:
                self.messages.append(msg)
            if callback:
                callback(err, msg)
            served += 1
        return served

    def _too_large(self, value: bytes | None) -> bool:
        return self.max_bytes is not None and len(value or b"") > self.max_bytes

    def flush(self, timeout: float = -1) -> int:
        self.poll(0)
        return 0

    def on(self, topic: str) -> list[FakeMessage]:
        return [m for m in self.messages if m.topic() == topic]


class FakeConsumer:
    """Hands out the given messages in batches and records commits."""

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

    def close(self) -> None:
        self.closed = True
