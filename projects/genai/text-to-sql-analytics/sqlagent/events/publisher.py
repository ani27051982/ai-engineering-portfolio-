# Author: Animesh Kumar Dubey

"""Synchronous publishing and the sinks the agent and the API write events to.

``EventPublisher.publish`` returns only after the broker acknowledged the record (or
raises), so a worker can commit its input safely after dead-lettering, and the API can
answer 202 for feedback truthfully.

Sinks: ``KafkaEvents`` publishes ``sql.query.executed`` (key = user id, so one user's
queries stay ordered on one partition) and ``sql.feedback.submitted``. ``DirectEvents``
is used when KAFKA_BOOTSTRAP_SERVERS is not set: it validates the same payloads against
the same schemas and hands them straight to the same handlers the workers run.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any, Protocol

from confluent_kafka import KafkaError, KafkaException

from ..config import Settings
from .kafka import make_producer
from .schemas import encode, validate

logger = logging.getLogger(__name__)


class PublishError(RuntimeError):
    pass


class RecordTooLarge(PublishError):
    """Over the producer's or the broker's size limit: sending it again cannot help."""


class EventPublisher:
    def __init__(self, producer: Any, role: str, timeout_s: float = 10.0) -> None:
        self.producer = producer
        self.role = role
        self.timeout_s = timeout_s

    def publish(
        self,
        topic: str,
        key: str | bytes,
        event_type: str,
        payload: dict[str, Any],
        correlation_id: str | None = None,
        headers: list[tuple[str, bytes]] | None = None,
        raw_value: bytes | None = None,
        timeout_s: float | None = None,
    ) -> dict[str, Any]:
        if raw_value is None:
            value, base_headers = encode(
                event_type, payload, producer=f"texttosql-{self.role}", correlation_id=correlation_id
            )
        else:
            value, base_headers = raw_value, []
        result: dict[str, Any] = {}

        def on_delivery(err: Any, msg: Any) -> None:
            if err is not None:
                result["error"] = err
            else:
                result.update(topic=msg.topic(), partition=msg.partition(), offset=msg.offset())

        try:
            self.producer.produce(
                topic,
                key=key.encode() if isinstance(key, str) else key,
                value=value,
                headers=base_headers + list(headers or []),
                on_delivery=on_delivery,
            )
        except BufferError as exc:  # the local queue is full: the broker has been away for a while
            raise PublishError(f"delivery to {topic} failed: {exc}") from exc
        except KafkaException as exc:
            raise _publish_error(topic, exc.args[0]) from exc
        timeout_s = self.timeout_s if timeout_s is None else timeout_s
        deadline = time.monotonic() + timeout_s
        self.producer.poll(0)
        while not result and time.monotonic() < deadline:
            self.producer.poll(0.05)
        if "error" in result:
            raise _publish_error(topic, result["error"])
        if not result:
            raise PublishError(f"no acknowledgement from {topic} within {timeout_s:g} s")
        return result

    def flush(self, timeout_s: float = 5.0) -> None:
        self.producer.flush(timeout_s)


def _publish_error(topic: str, error: Any) -> PublishError:
    too_large = isinstance(error, KafkaError) and error.code() == KafkaError.MSG_SIZE_TOO_LARGE
    return (RecordTooLarge if too_large else PublishError)(f"delivery to {topic} failed: {error}")


class EventSink(Protocol):
    backend: str

    def query_executed(self, event: dict[str, Any]) -> None: ...
    def feedback_submitted(self, event: dict[str, Any]) -> None: ...


class KafkaEvents:
    """After a publish that failed, the audit events of the next UNCONFIRMED_S seconds are handed
    to the producer without waiting for the broker (and still count as failed), so a Kafka
    outage costs one question the publish timeout, not every question."""

    backend = "kafka"
    UNCONFIRMED_S = 30.0

    def __init__(self, publisher: EventPublisher, settings: Settings) -> None:
        self.publisher = publisher
        self.settings = settings
        self._unconfirmed_until = 0.0

    @classmethod
    def from_settings(cls, settings: Settings) -> KafkaEvents:
        return cls(EventPublisher(make_producer(settings, "api"), "api", settings.kafka_publish_timeout_s), settings)

    def query_executed(self, event: dict[str, Any]) -> None:
        away = time.monotonic() < self._unconfirmed_until
        try:
            self.publisher.publish(
                self.settings.topic_query_executed,
                event["user_id"],
                "sql.query.executed",
                event,
                correlation_id=event["query_id"],
                timeout_s=0 if away else None,
            )
        except PublishError:
            if not away:
                self._unconfirmed_until = time.monotonic() + self.UNCONFIRMED_S
            raise

    def feedback_submitted(self, event: dict[str, Any]) -> None:
        self.publisher.publish(
            self.settings.topic_feedback,
            event["user_id"],
            "sql.feedback.submitted",
            event,
            correlation_id=event["query_id"],
        )

    def close(self) -> None:
        self.publisher.flush()


class DirectEvents:
    """No broker: validate and apply in process (the workers' handlers, called directly)."""

    backend = "direct"

    def __init__(self, on_query: Callable[[dict[str, Any]], Any], on_feedback: Callable[[dict[str, Any]], Any]) -> None:
        self.on_query = on_query
        self.on_feedback = on_feedback

    def query_executed(self, event: dict[str, Any]) -> None:
        validate("sql.query.executed", event)
        self.on_query(event)

    def feedback_submitted(self, event: dict[str, Any]) -> None:
        validate("sql.feedback.submitted", event)
        self.on_feedback(event)
