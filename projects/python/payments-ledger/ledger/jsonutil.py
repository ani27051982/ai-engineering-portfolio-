# Compact, stable JSON for API responses and stored idempotent responses, and the canonical
# request form that the idempotency request hash is computed from.
#
# Author: Animesh Kumar Dubey

"""One serializer for every response, so a replayed response is byte for byte the body
that was first sent."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from typing import Any


def ts(value: datetime | None) -> str | None:
    """UTC timestamp with microseconds and a Z suffix, or None."""
    if value is None:
        return None
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def to_json(obj: Any) -> str:
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False, default=_default)


def _default(value: Any) -> Any:
    if isinstance(value, datetime):
        return ts(value)
    raise TypeError(f"not JSON serializable: {type(value).__name__}")


def canonical_body(raw: bytes) -> bytes:
    """The bytes the request hash is taken over: a JSON body re-serialized with sorted keys
    and no whitespace (so key order and spacing do not change the hash); any other body
    (CSV, multipart) as sent; an empty body as empty."""
    if not raw.strip():
        return b""
    try:
        parsed = json.loads(raw)
        return json.dumps(parsed, separators=(",", ":"), sort_keys=True, ensure_ascii=False).encode("utf-8")
    except (ValueError, RecursionError):  # not JSON, or JSON that Python cannot read or write
        return raw


def request_hash(raw: bytes) -> str:
    return hashlib.sha256(canonical_body(raw)).hexdigest()
