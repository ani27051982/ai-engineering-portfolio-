# Author: Animesh Kumar Dubey

"""What the gateway publishes: one ``prediction.logged`` per scored version, and a
``model.promoted`` or ``model.rolled_back`` event per release action."""

from __future__ import annotations

import logging
from typing import Any

from ..comparison import PredictionRecord
from ..config import Settings
from . import MODEL_PROMOTED, MODEL_ROLLED_BACK, PREDICTION_LOGGED
from .codec import encode, iso, new_event_id
from .publishers import AsyncPublisher
from .schemas import SchemaError

logger = logging.getLogger(__name__)


def prediction_payload(record: PredictionRecord, event_id: str | None = None) -> dict[str, Any]:
    return {
        "event_id": event_id or new_event_id(),
        "occurred_at": iso(record.ts),
        "model_name": record.model_name,
        "window_id": record.window_id,
        "request_id": record.request_id,
        "version": record.version,
        "role": record.role,
        "route": record.route,
        "prediction": record.prediction,
        "probability": record.probability,
        "latency_ms": record.latency_ms,
        "error": None if record.error is None else record.error[:1000],
        "replica": record.replica or None,
    }


class EventPublisher:
    def __init__(self, settings: Settings, publisher: AsyncPublisher) -> None:
        self.settings = settings
        self.publisher = publisher
        self.producer_name = f"{settings.kafka_client_id}-gateway"

    def _send(self, event_type: str, topic: str, key: str, payload: dict[str, Any],
              correlation_id: str | None) -> bool:
        try:
            record = encode(event_type, topic, key, payload, correlation_id=correlation_id,
                            producer=self.producer_name)
        except SchemaError:
            logger.exception("%s payload failed its schema; not published", event_type)
            self.publisher.count_invalid()
            return False
        return self.publisher.publish(record)

    def prediction(self, record: PredictionRecord) -> bool:
        """Key = request id: the served record and its mirror copy share a partition. The id
        that the caller sent travels in the correlation-id header, so consumers of the previous
        version, whose schema is closed, still accept the record."""
        return self._send(PREDICTION_LOGGED, self.settings.topic_predictions,
                          record.request_id, prediction_payload(record),
                          record.caller_id or record.request_id)

    def promoted(self, from_version: str | None, to_version: str, window_id: str,
                 evidence: dict[str, Any]) -> bool:
        payload = {
            "event_id": new_event_id(),
            "occurred_at": iso(),
            "model_name": self.settings.model_name,
            "from_version": from_version,
            "to_version": to_version,
            "window_id": window_id,
            "evidence": evidence,
            "replica": self.settings.replica_id or None,
        }
        return self._send(MODEL_PROMOTED, self.settings.topic_releases,
                          self.settings.model_name, payload, payload["event_id"])

    def rolled_back(self, from_version: str | None, to_version: str) -> bool:
        payload = {
            "event_id": new_event_id(),
            "occurred_at": iso(),
            "model_name": self.settings.model_name,
            "from_version": from_version,
            "to_version": to_version,
            "replica": self.settings.replica_id or None,
        }
        return self._send(MODEL_ROLLED_BACK, self.settings.topic_releases,
                          self.settings.model_name, payload, payload["event_id"])

    def stats(self) -> dict[str, int]:
        return self.publisher.stats()

    def close(self, timeout_s: float = 5.0) -> int:
        return self.publisher.close(timeout_s)
