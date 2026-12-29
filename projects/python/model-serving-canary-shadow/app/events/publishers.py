# Author: Animesh Kumar Dubey

"""Two ways to publish through a confluent-style producer.

``AsyncPublisher`` never blocks and never raises. The gateway uses it for
``prediction.logged`` and the release events: a full local buffer drops the record and
counts it, a background thread serves delivery reports, so a slow or absent broker never
slows down or fails ``POST /predict`` or an admin call.

``SyncPublisher`` waits for the broker's acknowledgement (acks=all) and raises if it does
not come in time. The log consumer uses it for dead letters: it commits an offset only
after the dead-letter copy of a bad record is durable.

Both take any object with the producer methods they call (``produce``, ``poll``,
``flush``, ``__len__``), so tests pass a fake in place of ``confluent_kafka.Producer``.
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any

from .codec import OutgoingRecord

logger = logging.getLogger(__name__)


class PublishError(RuntimeError):
    """The broker did not acknowledge the record in time, or rejected it."""


class RecordTooLarge(PublishError):
    """The record is over the size limit: sending it again cannot help."""


MSG_SIZE_TOO_LARGE = 10  # RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE (checked in a test)


def _publish_error(what: str, err: Any) -> PublishError:
    too_large = hasattr(err, "code") and err.code() == MSG_SIZE_TOO_LARGE
    return (RecordTooLarge if too_large else PublishError)(f"{what}: {err}")


class AsyncPublisher:
    COUNTERS = ("enqueued", "delivered", "delivery_failed", "dropped_buffer_full",
                "dropped_invalid", "errors")

    def __init__(self, producer: Any, poll_interval_s: float = 0.2,
                 start_thread: bool = True) -> None:
        self.producer = producer
        self.poll_interval_s = poll_interval_s
        self._lock = threading.Lock()
        self._counts = {name: 0 for name in self.COUNTERS}
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        if start_thread:
            self._thread = threading.Thread(target=self._poll_loop, name="kafka-producer-poll",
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
        except Exception:  # noqa: BLE001 - events must never fail the request
            logger.exception("event could not be enqueued for %s", record.topic)
            self._inc("errors")
            return False
        self._inc("enqueued")
        return True

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is None:
            self._inc("delivered")
        else:
            self._inc("delivery_failed")
            logger.warning("event not delivered: %s", err)

    def _poll_loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.producer.poll(self.poll_interval_s)
            except Exception:  # noqa: BLE001
                logger.exception("producer poll failed")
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
            logger.exception("producer flush failed")
            return -1


class SyncPublisher:
    def __init__(self, producer: Any, timeout_s: float = 10.0) -> None:
        self.producer = producer
        self.timeout_s = timeout_s
        self.published = 0
        self.failed = 0

    def publish(self, record: OutgoingRecord) -> None:
        done = threading.Event()
        box: dict[str, Any] = {}

        def on_delivery(err: Any, msg: Any) -> None:
            box["err"] = err
            done.set()

        try:
            self.producer.produce(record.topic, value=record.value, key=record.key,
                                  headers=record.headers, on_delivery=on_delivery)
        except BufferError as exc:
            self.failed += 1
            raise PublishError(f"producer queue full: {exc}") from exc
        except Exception as exc:  # noqa: BLE001 - KafkaException: refused before sending
            self.failed += 1
            raise _publish_error(f"{record.topic} refused the record",
                                 exc.args[0] if exc.args else exc) from exc
        deadline = time.monotonic() + self.timeout_s
        while not done.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self.failed += 1
                raise PublishError(f"no acknowledgement from Kafka within {self.timeout_s:g}s "
                                   f"for topic {record.topic}")
            self.producer.poll(min(0.1, remaining))  # serves delivery callbacks
        if box["err"] is not None:
            self.failed += 1
            raise _publish_error(f"delivery to {record.topic} failed", box["err"])
        self.published += 1

    def close(self, timeout_s: float = 5.0) -> int:
        return self.producer.flush(timeout_s)
