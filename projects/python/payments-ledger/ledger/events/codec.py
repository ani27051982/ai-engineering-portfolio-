# Turning outbox rows into Kafka records and consumed records back into validated events.
#
# Author: Animesh Kumar Dubey

"""JSON value (sorted keys, compact), the payment id as the key, and typed headers:
``event-id``, ``event-type``, ``schema``, ``schema-version``, ``content-type``, ``producer``,
``correlation-id`` (the payment id) and ``outbox-id``."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

from . import PAYMENT_EVENT_SCHEMA
from .schemas import SchemaError, SchemaRegistry, registry

H_EVENT_ID = "event-id"
H_EVENT_TYPE = "event-type"
H_SCHEMA = "schema"
H_SCHEMA_VERSION = "schema-version"
H_CONTENT_TYPE = "content-type"
H_PRODUCER = "producer"
H_CORRELATION_ID = "correlation-id"
H_OUTBOX_ID = "outbox-id"
CONTENT_TYPE = "application/json"


class PoisonMessage(ValueError):
    """A record that can never be processed (not JSON, unknown schema version, schema
    violation, key not matching the payload). Retrying cannot help: it is dead-lettered."""


@dataclass(frozen=True)
class OutgoingRecord:
    topic: str
    key: bytes
    value: bytes
    headers: list[tuple[str, bytes]]


@dataclass(frozen=True)
class DecodedEvent:
    event_id: str
    event_type: str
    version: int
    key: str | None
    payload: dict[str, Any]
    headers: dict[str, str] = field(default_factory=dict)


def dumps(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")


def headers_to_dict(headers: Any) -> dict[str, str]:
    if not headers:
        return {}
    items = headers.items() if isinstance(headers, dict) else headers
    out: dict[str, str] = {}
    for name, value in items:
        if isinstance(value, bytes):
            value = value.decode("utf-8", errors="replace")
        out[str(name)] = "" if value is None else str(value)
    return out


def payment_event_headers(payload: dict[str, Any], version: int, producer: str) -> dict[str, str]:
    return {
        H_EVENT_ID: payload["event_id"],
        H_EVENT_TYPE: payload["event_type"],
        H_SCHEMA: PAYMENT_EVENT_SCHEMA,
        H_SCHEMA_VERSION: str(version),
        H_CONTENT_TYPE: CONTENT_TYPE,
        H_PRODUCER: producer,
        H_CORRELATION_ID: payload["payment_id"],
    }


def encode(
    topic: str, key: str, payload: dict[str, Any], headers: dict[str, str], outbox_id: int | None = None
) -> OutgoingRecord:
    out = [(k, v.encode("utf-8")) for k, v in headers.items()]
    if outbox_id is not None:
        out.append((H_OUTBOX_ID, str(outbox_id).encode()))
    return OutgoingRecord(topic, key.encode("utf-8"), dumps(payload), out)


def decode(message: Any, schemas: SchemaRegistry | None = None) -> DecodedEvent:
    """Decode and validate a consumed payment event (a confluent Message or a fake)."""
    schemas = schemas or registry()
    headers = headers_to_dict(message.headers())
    if headers.get(H_SCHEMA, PAYMENT_EVENT_SCHEMA) != PAYMENT_EVENT_SCHEMA:
        raise PoisonMessage(f"unexpected schema {headers.get(H_SCHEMA)!r}")
    raw_version = headers.get(H_SCHEMA_VERSION, "")
    if not (raw_version.isascii() and raw_version.isdigit() and len(raw_version) < 10):
        raise PoisonMessage(f"missing or invalid {H_SCHEMA_VERSION} header: {raw_version!r}")
    version = int(raw_version)
    raw = message.value()
    if raw is None:
        raise PoisonMessage("record has no value")
    try:
        payload = json.loads(raw)
    except (ValueError, RecursionError) as exc:  # not JSON, a number of 5000 digits, 100000 brackets
        raise PoisonMessage(f"value is not JSON: {exc}") from exc
    try:
        schemas.validate(PAYMENT_EVENT_SCHEMA, version, payload)
    except (SchemaError, RecursionError) as exc:
        raise PoisonMessage(str(exc)) from exc
    raw_key = message.key()
    key = raw_key.decode("utf-8", errors="replace") if isinstance(raw_key, bytes) else raw_key
    if key != payload["payment_id"]:
        raise PoisonMessage(f"record key {key!r} does not match payment_id {payload['payment_id']!r}")
    return DecodedEvent(payload["event_id"], payload["event_type"], version, key, payload, headers)
