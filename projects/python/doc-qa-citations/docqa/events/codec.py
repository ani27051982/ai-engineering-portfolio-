# Author: Animesh Kumar Dubey

"""Turning payloads into Kafka records and back: JSON value, string key, typed headers."""

from __future__ import annotations

import json
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from .schemas import SchemaError, SchemaRegistry, registry

H_EVENT_TYPE = "event-type"
H_SCHEMA_VERSION = "schema-version"
H_CORRELATION_ID = "correlation-id"
H_CONTENT_TYPE = "content-type"
H_PRODUCER = "producer"
CONTENT_TYPE = "application/json"


class PoisonMessage(ValueError):
    """A record that can never be processed: not JSON, wrong type, unknown version,
    schema violation or a key that does not match the payload. Retrying cannot help."""


@dataclass(frozen=True)
class OutgoingRecord:
    topic: str
    key: bytes
    value: bytes
    headers: list[tuple[str, bytes]]


@dataclass(frozen=True)
class DecodedEvent:
    event_type: str
    version: int
    key: str | None
    payload: dict[str, Any]
    headers: dict[str, str] = field(default_factory=dict)

    @property
    def correlation_id(self) -> str | None:
        return self.headers.get(H_CORRELATION_ID)


def new_event_id() -> str:
    return uuid.uuid4().hex


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def headers_to_dict(headers: Any) -> dict[str, str]:
    """confluent returns headers as a list of (str, bytes) tuples, or None."""
    if not headers:
        return {}
    items = headers.items() if isinstance(headers, dict) else headers
    out: dict[str, str] = {}
    for name, value in items:
        if isinstance(value, bytes):
            value = value.decode("utf-8", errors="replace")
        out[str(name)] = "" if value is None else str(value)
    return out


def encode(event_type: str, topic: str, key: str, payload: dict[str, Any], *,
           correlation_id: str | None = None, producer: str = "docqa",
           schemas: SchemaRegistry | None = None) -> OutgoingRecord:
    """Validate the payload against the newest schema of its type and build the record."""
    schemas = schemas or registry()
    version = schemas.latest(event_type)
    schemas.validate(event_type, version, payload)
    headers = [
        (H_EVENT_TYPE, event_type.encode()),
        (H_SCHEMA_VERSION, str(version).encode()),
        (H_CONTENT_TYPE, CONTENT_TYPE.encode()),
        (H_PRODUCER, producer.encode()),
    ]
    if correlation_id:
        headers.append((H_CORRELATION_ID, correlation_id.encode()))
    value = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return OutgoingRecord(topic, key.encode("utf-8"), value, headers)


def decode(message: Any, expected_type: str, *, key_field: str | None = None,
           schemas: SchemaRegistry | None = None) -> DecodedEvent:
    """Decode and validate a consumed record (a confluent Message or a fake with the same
    methods). Raises PoisonMessage for anything that retrying cannot fix."""
    schemas = schemas or registry()
    headers = headers_to_dict(message.headers())
    event_type = headers.get(H_EVENT_TYPE)
    if event_type != expected_type:
        raise PoisonMessage(f"expected event type {expected_type}, got {event_type!r}")
    raw_version = headers.get(H_SCHEMA_VERSION, "")
    if not re.fullmatch(r"[0-9]{1,9}", raw_version):
        raise PoisonMessage(f"missing or invalid {H_SCHEMA_VERSION} header: {raw_version!r}")
    version = int(raw_version)
    raw = message.value()
    if raw is None:
        raise PoisonMessage("record has no value")
    try:
        payload = json.loads(raw)
    except (ValueError, RecursionError) as exc:  # also a number too long for Python
        raise PoisonMessage(f"value is not JSON: {exc}") from exc
    try:
        schemas.validate(expected_type, version, payload)
    except SchemaError as exc:
        raise PoisonMessage(str(exc)) from exc
    raw_key = message.key()
    key = raw_key.decode("utf-8", errors="replace") if isinstance(raw_key, bytes) else raw_key
    if key_field and key != payload.get(key_field):
        raise PoisonMessage(f"record key {key!r} does not match {key_field} "
                            f"{payload.get(key_field)!r}")
    return DecodedEvent(expected_type, version, key, payload, headers)
