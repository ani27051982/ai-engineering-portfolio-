# Author: Animesh Kumar Dubey

"""What the API publishes: document.uploaded (Kafka mode) and question.answered."""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

from ..answer import AnswerResult
from ..config import Settings
from . import QUESTION_ANSWERED, UPLOADED
from .analytics import question_event
from .codec import encode, new_event_id, utc_now
from .publishers import AsyncPublisher, Delivery, SyncPublisher
from .schemas import SchemaError

logger = logging.getLogger(__name__)

ProducerFactory = Callable[[str], Any]


class EventClients:
    """Holds the API's two publishers; either can be None (that feature is off)."""

    def __init__(self, settings: Settings, uploads: SyncPublisher | None = None,
                 analytics: AsyncPublisher | None = None) -> None:
        self.settings = settings
        self.uploads = uploads
        self.analytics = analytics

    @classmethod
    def from_settings(cls, settings: Settings,
                      producer_factory: ProducerFactory | None = None) -> EventClients:
        mode = settings.resolved_ingest_mode()
        if not settings.kafka_bootstrap_servers:
            return cls(settings)
        if producer_factory is None:
            from .kafka import make_producer

            def producer_factory(role: str) -> Any:
                return make_producer(settings, role)

        uploads = (SyncPublisher(producer_factory("api"), settings.publish_timeout_s)
                   if mode == "kafka" else None)
        analytics = AsyncPublisher(producer_factory("analytics")) \
            if settings.analytics_events else None
        return cls(settings, uploads, analytics)

    @property
    def kafka_ingest(self) -> bool:
        return self.uploads is not None

    def publish_uploaded(self, *, document_id: str, sha256: str, filename: str,
                         content_type: str, size_bytes: int,
                         correlation_id: str | None) -> Delivery:
        """Blocks until the broker acknowledges (acks=all); raises PublishError if not."""
        if self.uploads is None:
            raise RuntimeError("Kafka ingestion is not enabled")
        record = encode(UPLOADED, self.settings.topic_uploaded, document_id, {
            "event_id": new_event_id(),
            "occurred_at": utc_now(),
            "document_id": document_id,
            "sha256": sha256,
            "filename": filename,
            "content_type": content_type,
            "size_bytes": size_bytes,
        }, correlation_id=correlation_id, producer=f"{self.settings.kafka_client_id}-api")
        return self.uploads.publish(record)

    def publish_question(self, result: AnswerResult | dict, latency_ms: float,
                         correlation_id: str | None = None,
                         cache_hit: bool | None = None) -> bool:
        """Non-blocking and never raises: analytics must not affect the answer."""
        if self.analytics is None:
            return False
        try:
            payload = question_event(result, latency_ms,
                                     self.settings.analytics_include_question, cache_hit)
            record = encode(QUESTION_ANSWERED, self.settings.topic_questions,
                            payload["question_sha256"], payload,
                            correlation_id=correlation_id,
                            producer=f"{self.settings.kafka_client_id}-api")
        except SchemaError as exc:
            logger.warning("question.answered event dropped: %s", exc)
            self.analytics.count_invalid()
            return False
        except Exception:  # noqa: BLE001
            logger.exception("question.answered event could not be built")
            self.analytics.count_invalid()
            return False
        return self.analytics.publish(record)

    def stats(self) -> dict[str, Any]:
        return {
            "kafka": bool(self.settings.kafka_bootstrap_servers),
            "uploads": self.uploads.stats() if self.uploads else None,
            "analytics": self.analytics.stats() if self.analytics else None,
        }

    def close(self, timeout_s: float = 5.0) -> None:
        if self.analytics is not None:
            left = self.analytics.close(timeout_s)
            if left:
                logger.warning("%d analytics events were not delivered before shutdown", left)
        if self.uploads is not None:
            self.uploads.close(timeout_s)
