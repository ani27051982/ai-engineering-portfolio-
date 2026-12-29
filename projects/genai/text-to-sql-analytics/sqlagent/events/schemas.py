# Author: Animesh Kumar Dubey

"""JSON Schemas for event payloads (schemas/<event type>.v<N>.json) and the codec."""

from __future__ import annotations

import json
import math
import os
import re
import uuid
from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

from ..config import PROJECT_ROOT
from ..text import is_storable

SCHEMA_VERSION = "1"
CONTENT_TYPE = "application/json"


class SchemaError(ValueError):
    """The payload does not match its JSON Schema (a poison record when consumed)."""


def schema_dir() -> Path:
    return Path(os.environ.get("SQLAGENT_SCHEMA_DIR", PROJECT_ROOT / "schemas"))


@lru_cache(maxsize=16)
def validator(event_type: str, version: str = SCHEMA_VERSION) -> Draft202012Validator:
    path = schema_dir() / f"{event_type}.v{version}.json"
    if not path.exists():
        raise SchemaError(f"no schema for {event_type} version {version}")
    schema = json.loads(path.read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def validate(event_type: str, payload: dict[str, Any], version: str = SCHEMA_VERSION) -> None:
    errors = sorted(validator(event_type, version).iter_errors(payload), key=lambda e: list(e.path))
    if errors:
        first = errors[0]
        where = "/".join(str(p) for p in first.path) or "(root)"
        raise SchemaError(f"{event_type} v{version} invalid at {where}: {first.message[:500]}")
    try:  # jsonschema leaves "format": "date-time" unchecked
        datetime.fromisoformat(payload["occurred_at"])
    except ValueError as exc:
        raise SchemaError(f"{event_type} v{version} invalid at occurred_at: {str(exc)[:200]}") from exc
    for name, value in payload.items():
        for text in value if isinstance(value, list) else [value]:
            if isinstance(text, str) and not is_storable(text):
                raise SchemaError(f"{event_type} v{version} invalid at {name}: text that cannot be stored")
            if isinstance(text, float) and not math.isfinite(text):
                raise SchemaError(f"{event_type} v{version} invalid at {name}: not a finite number")


def new_event(event_type: str, **fields: Any) -> dict[str, Any]:
    return {
        "event_id": uuid.uuid4().hex,
        "event_type": event_type,
        "occurred_at": datetime.now(UTC).isoformat(timespec="milliseconds"),
        **fields,
    }


def encode(
    event_type: str, payload: dict[str, Any], *, producer: str, correlation_id: str | None = None
) -> tuple[bytes, list[tuple[str, bytes]]]:
    validate(event_type, payload)
    headers = [
        ("event-type", event_type.encode()),
        ("schema-version", SCHEMA_VERSION.encode()),
        ("content-type", CONTENT_TYPE.encode()),
        ("producer", producer.encode()),
    ]
    if correlation_id:
        headers.append(("correlation-id", correlation_id.encode()))
    return json.dumps(payload, separators=(",", ":")).encode(), headers


def header_map(headers: list[tuple[str, bytes | None]] | None) -> dict[str, str]:
    out: dict[str, str] = {}
    for key, value in headers or []:
        out[key] = value.decode("utf-8", "replace") if isinstance(value, bytes) else (value or "")
    return out


def decode(expected_type: str, value: bytes | None, headers: list[tuple[str, bytes | None]] | None) -> dict[str, Any]:
    """Parse and validate a consumed record; raises SchemaError for anything malformed."""
    meta = header_map(headers)
    if meta.get("event-type", expected_type) != expected_type:
        raise SchemaError(f"unexpected event-type header {meta.get('event-type')!r}")
    version = meta.get("schema-version", SCHEMA_VERSION)
    if not re.fullmatch(r"[0-9]{1,4}", version):  # it becomes part of a file name
        raise SchemaError(f"unknown schema-version header {version[:40]!r}")
    if value is None:
        raise SchemaError("record has no value")
    try:
        payload = json.loads(value)
    except (ValueError, RecursionError) as exc:
        raise SchemaError(f"value is not JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise SchemaError("value is not a JSON object")
    validate(expected_type, payload, version)
    return payload
