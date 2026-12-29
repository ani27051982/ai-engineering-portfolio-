# Author: Animesh Kumar Dubey

"""Two ways to publish through a confluent-style producer.

``SyncPublisher`` waits for the broker's acknowledgement (acks=all) and raises if it does
not come in time. It is used where Kafka is the transport: an upload is only accepted
(202) once its ``document.uploaded`` event is durable, and the worker only commits an
offset after its ``document.ingested`` or dead-letter record is durable.

``AsyncPublisher`` never blocks and never raises. It is used for analytics: a full
local buffer drops the event and counts it, a background thread serves delivery reports,
so a slow or absent broker never slows down or fails ``POST /ask``.

Both take any object with the producer methods they call (``produce``, ``poll``,
``flush``, ``__len__``), so tests pass a fake in place of ``confluent_kafka.Producer``.
"""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass
from typing import Any

from .codec import OutgoingRecord

logger = logging.getLogger(__name__)


class PublishError(RuntimeError):
    """The broker did not acknowledge the record in time, or rejected it."""


@dataclass(frozen=True)
class Delivery:
    topic: str
    partition: int
    offset: int


class SyncPublisher:
    def __init__(self, producer: Any, timeout_s: float = 10.0) -> None:
        self.producer = producer
        self.timeout_s = timeout_s
        self._lock = threading.Lock()
        self.published = 0
        self.failed = 0

    def publish(self, record: OutgoingRecord) -> Delivery:
        done = threading.Event()
        box: dict[str, Any] = {}

        def on_delivery(err: Any, msg: Any) -> None:
            box["err"], box["msg"] = err, msg
            done.set()

        try:
            self.producer.produce(record.topic, value=record.value, key=record.key,
                                  headers=record.headers, on_delivery=on_delivery)
        except BufferError as exc:
            self._count(ok=False)
            raise PublishError(f"producer queue full: {exc}") from exc
        except Exception as exc:  # KafkaException: refused before it was sent (too large)
            self._count(ok=False)
            raise PublishError(f"record for {record.topic} refused: {exc}") from exc
        deadline = time.monotonic() + self.timeout_s
        while not done.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self._count(ok=False)
                raise PublishError(f"no acknowledgement from Kafka within {self.timeout_s:g}s "
                                   f"for topic {record.topic}")
            self.producer.poll(min(0.1, remaining))  # serves delivery callbacks
        err = box["err"]
        if err is not None:
            self._count(ok=False)
            raise PublishError(f"delivery to {record.topic} failed: {err}")
        msg = box["msg"]
        self._count(ok=True)
        return Delivery(msg.topic(), msg.partition(), msg.offset())

    def _count(self, ok: bool) -> None:
        with self._lock:
            if ok:
                self.published += 1
            else:
                self.failed += 1

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {"published": self.published, "failed": self.failed}

    def close(self, timeout_s: float = 5.0) -> int:
        return self.producer.flush(timeout_s)


class AsyncPublisher:
    def __init__(self, producer: Any, poll_interval_s: float = 0.2,
                 start_thread: bool = True) -> None:
        self.producer = producer
        self.poll_interval_s = poll_interval_s
        self._lock = threading.Lock()
        self._counts = {"enqueued": 0, "delivered": 0, "delivery_failed": 0,
                        "dropped_buffer_full": 0, "dropped_invalid": 0, "errors": 0}
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        if start_thread:
            self._thread = threading.Thread(target=self._poll_loop, name="analytics-producer",
                                            daemon=True)
            self._thread.start()

    def _inc(self, name: str) -> None:
        with self._lock:
            self._counts[name] += 1

    def count_invalid(self) -> None:
        self._inc("dropped_invalid")

    def publish(self, record: OutgoingRecord) -> bool:
        """Hand the record to the producer's bounded buffer. Never raises."""
        try:
            self.producer.produce(record.topic, value=record.value, key=record.key,
                                  headers=record.headers, on_delivery=self._on_delivery)
        except BufferError:
            self._inc("dropped_buffer_full")
            return False
        except Exception:  # noqa: BLE001 - analytics must never fail the request
            logger.exception("analytics event could not be enqueued")
            self._inc("errors")
            return False
        self._inc("enqueued")
        return True

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is None:
            self._inc("delivered")
        else:
            self._inc("delivery_failed")
            logger.warning("analytics event not delivered: %s", err)

    def _poll_loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.producer.poll(self.poll_interval_s)
            except Exception:  # noqa: BLE001
                logger.exception("analytics producer poll failed")
                self._stop.wait(self.poll_interval_s)

    def poll(self, timeout_s: float = 0) -> None:
        """Serve delivery reports now (tests use this instead of the thread)."""
        self.producer.poll(timeout_s)

    def stats(self) -> dict[str, int]:
        with self._lock:
            counts = dict(self._counts)
        try:
            counts["in_buffer"] = len(self.producer)
        except TypeError:
            pass
        return counts

    def close(self, timeout_s: float = 5.0) -> int:
        """Stop the poll thread and flush; returns how many records were left unsent."""
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout_s)
        try:
            return self.producer.flush(timeout_s)
        except Exception:  # noqa: BLE001
            logger.exception("analytics producer flush failed")
            return -1
