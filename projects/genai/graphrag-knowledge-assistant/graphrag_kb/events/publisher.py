# Author: Animesh Kumar Dubey

"""Synchronous publishing: a call returns only after the broker acknowledged the record
(or raises), so the API can answer 202 truthfully and a worker can commit safely."""

from __future__ import annotations

import time
from typing import Any

from confluent_kafka import KafkaException

from ..config import Settings
from ..models import Document
from .kafka import is_too_large, make_producer
from .schemas import encode, new_event


class PublishError(RuntimeError):
    """The broker did not acknowledge the record: it is away, or refuses writes for now."""


class RecordTooLarge(RuntimeError):
    """The broker never accepts this record, so publishing it again does not help."""


class EventPublisher:
    def __init__(self, producer: Any, role: str, timeout_s: float = 10.0) -> None:
        self.producer = producer
        self.role = role
        self.timeout_s = timeout_s

    def publish(
        self,
        topic: str,
        key: str,
        event_type: str,
        payload: dict[str, Any],
        correlation_id: str | None = None,
        headers: list[tuple[str, bytes]] | None = None,
        raw_value: bytes | None = None,
    ) -> dict[str, Any]:
        if raw_value is None:
            value, base_headers = encode(
                event_type, payload, producer=f"graphrag-{self.role}", correlation_id=correlation_id
            )
        else:
            value, base_headers = raw_value, []
        result: dict[str, Any] = {}

        def on_delivery(err: Any, msg: Any) -> None:
            if err is not None:
                result["error"] = str(err)
                result["too_large"] = is_too_large(err)
            else:
                result.update(topic=msg.topic(), partition=msg.partition(), offset=msg.offset())

        try:
            self.producer.produce(
                topic,
                key=key.encode(),
                value=value,
                headers=base_headers + list(headers or []),
                on_delivery=on_delivery,
            )
        except KafkaException as exc:  # the client's own size limit
            if exc.args and is_too_large(exc.args[0]):
                raise RecordTooLarge(f"a record for {topic} is too large: {exc}") from exc
            raise PublishError(f"publishing to {topic} failed: {exc}") from exc
        except BufferError as exc:
            raise PublishError(f"publishing to {topic} failed: the producer queue is full") from exc
        deadline = time.monotonic() + self.timeout_s
        while not result and time.monotonic() < deadline:
            self.producer.poll(0.05)
        if result.get("too_large"):
            raise RecordTooLarge(f"a record for {topic} is too large: {result['error']}")
        if "error" in result:
            raise PublishError(f"delivery to {topic} failed: {result['error']}")
        if not result:
            raise PublishError(f"no acknowledgement from {topic} within {self.timeout_s}s")
        return result

    def flush(self, timeout_s: float = 5.0) -> None:
        self.producer.flush(timeout_s)


class DocumentPublisher(EventPublisher):
    """Used by the API: one kg.document.ingested record per stored document."""

    def __init__(self, producer: Any, settings: Settings) -> None:
        super().__init__(producer, "api", settings.kafka_publish_timeout_s)
        self.topic = settings.topic_ingested

    @classmethod
    def from_settings(cls, settings: Settings) -> DocumentPublisher:
        return cls(make_producer(settings, "api"), settings)

    def publish_ingested(self, doc: Document, correlation_id: str | None = None) -> dict[str, Any]:
        payload = new_event(
            "kg.document.ingested",
            doc_id=doc.doc_id,
            content_hash=doc.content_hash,
            title=doc.title[:300],
            source=doc.source[:200],
        )
        return self.publish(self.topic, doc.doc_id, "kg.document.ingested", payload, correlation_id)
