# Author: Animesh Kumar Dubey

"""Message envelopes for the Kafka topics: JSON Schema validation on produce and on consume, plus headers.

Every message carries its schema version twice: as the `schema_version` field (so a stored payload is
self-describing) and as the `schema-version` header (so a consumer can reject or route a message without
parsing it). Schemas live in schemas/<type>.v<version>.json at the project root.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from functools import cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

SCHEMA_VERSION = 1
SUPPORTED_VERSIONS = frozenset({1})

TRIAL_REQUESTED = "trial.requested"
TRIAL_COMPLETED = "trial.completed"
RUN_COMPLETED = "run.completed"
MESSAGE_TYPES = (TRIAL_REQUESTED, TRIAL_COMPLETED, RUN_COMPLETED)

H_SCHEMA_VERSION = "schema-version"
H_MESSAGE_TYPE = "message-type"
H_CONTENT_TYPE = "content-type"
H_CORRELATION_ID = "correlation-id"   # the run id: one id across coordinator, workers and dead letters
H_RUN_ID = "evalh-run-id"
H_TRIAL_ID = "evalh-trial-id"
H_PRODUCER = "producer-id"

# Dead-letter headers: the error plus where the original message came from.
H_DLQ_REASON = "dlq-reason"            # "agent-failed" or "poison"
H_DLQ_ERROR = "dlq-error"
H_DLQ_ATTEMPTS = "dlq-attempts"
H_DLQ_TOPIC = "dlq-original-topic"
H_DLQ_PARTITION = "dlq-original-partition"
H_DLQ_OFFSET = "dlq-original-offset"
H_DLQ_WORKER = "dlq-worker"
H_DLQ_FAILED_AT = "dlq-failed-at"
H_DLQ_VALUE_DROPPED = "dlq-value-dropped"  # size of a request too large to copy; read it at the original offset

Headers = list[tuple[str, bytes]]


class MessageError(ValueError):
    """A message does not match its schema, has an unsupported version or is not JSON."""


def schema_dir() -> Path:
    override = os.environ.get("EVALH_SCHEMA_DIR")
    return Path(override) if override else Path(__file__).resolve().parents[2] / "schemas"


@cache
def validator(msg_type: str, version: int = SCHEMA_VERSION) -> Draft202012Validator:
    path = schema_dir() / f"{msg_type}.v{version}.json"
    schema = json.loads(path.read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=Draft202012Validator.FORMAT_CHECKER)


def validate(msg_type: str, payload: Any, version: int = SCHEMA_VERSION) -> None:
    errors = sorted(validator(msg_type, version).iter_errors(payload), key=lambda e: list(e.absolute_path))
    if errors:
        first = errors[0]
        where = "/".join(str(p) for p in first.absolute_path) or "(root)"
        more = f" (+{len(errors) - 1} more)" if len(errors) > 1 else ""
        raise MessageError(f"{msg_type} v{version} invalid at {where}: {first.message}{more}")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def header_map(headers: Headers | None) -> dict[str, str]:
    """Kafka headers (list of name, bytes) as a dict of strings; the last value of a repeated name wins."""
    out: dict[str, str] = {}
    for name, value in headers or []:
        if value is None:
            continue
        out[name] = value.decode("utf-8", errors="replace") if isinstance(value, bytes) else str(value)
    return out


def encode(msg_type: str, payload: dict[str, Any], *, producer_id: str,
           extra_headers: dict[str, str] | None = None) -> tuple[bytes, Headers]:
    """Validate and serialise. Raises MessageError: an invalid message never reaches the topic."""
    validate(msg_type, payload)
    value = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    headers = {
        H_SCHEMA_VERSION: str(SCHEMA_VERSION),
        H_MESSAGE_TYPE: msg_type,
        H_CONTENT_TYPE: "application/json",
        H_PRODUCER: producer_id,
    }
    if "run_id" in payload:
        headers[H_CORRELATION_ID] = headers[H_RUN_ID] = payload["run_id"]
    if "trial_id" in payload:
        headers[H_TRIAL_ID] = payload["trial_id"]
    headers.update(extra_headers or {})
    return value, [(k, v.encode("utf-8")) for k, v in headers.items()]


def decode(msg_type: str, value: bytes | None, headers: Headers | None) -> dict[str, Any]:
    """Check the version header, parse and validate. Raises MessageError for anything unusable (poison)."""
    h = header_map(headers)
    version_s = h.get(H_SCHEMA_VERSION)
    if version_s is None:
        raise MessageError(f"missing {H_SCHEMA_VERSION} header")
    try:
        version = int(version_s)
    except ValueError:
        raise MessageError(f"bad {H_SCHEMA_VERSION} header {version_s!r}") from None
    if version not in SUPPORTED_VERSIONS:
        raise MessageError(f"unsupported schema version {version} (supported: {sorted(SUPPORTED_VERSIONS)})")
    if h.get(H_MESSAGE_TYPE, msg_type) != msg_type:
        raise MessageError(f"expected message type {msg_type}, got {h[H_MESSAGE_TYPE]}")
    if value is None:
        raise MessageError("empty message value")
    try:
        payload = json.loads(value)
    except (ValueError, RecursionError) as exc:  # ValueError also for a number of more than 4,300 digits
        raise MessageError(f"value is not JSON: {exc}") from None
    validate(msg_type, payload, version)
    return payload
