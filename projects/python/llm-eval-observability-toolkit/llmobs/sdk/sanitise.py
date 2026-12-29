# What the tracer does to a finished span just before it leaves the process: redact personal data in
# every text, leave the content out when capture is off, turn attribute values into the types of
# schemas/span.v1.schema.json and cut texts to its limits, so the collector does not refuse the span.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import hashlib
import json
import math
import re
from typing import Any

from llmobs.sdk.redaction import Redactor
from llmobs.util import MAX_SPAN_BYTES

CONTENT_ATTRIBUTES = ("gen_ai.prompt", "gen_ai.completion", "llmobs.retrieval.documents")
# Ids and technical names, which must stay exactly as they are.
NOT_REDACTED = frozenset(
    {
        "user.id",
        "llmobs.run_id",
        "gen_ai.system",
        "gen_ai.operation.name",
        "gen_ai.request.model",
        "gen_ai.response.model",
        "gen_ai.response.finish_reasons",
    }
)
# How many items were masked in the text; the pii_leak evaluator reads the completion's count.
COUNTERS = {"gen_ai.prompt": "llmobs.redactions.prompt", "gen_ai.completion": "llmobs.redactions.completion"}
MAX_NAME, MAX_MESSAGE = 256, 1024
MAX_TEXT, MAX_ITEMS, MAX_ITEM_TEXT = 32_768, 64, 8192
_LIMITS = {"gen_ai.prompt": 200_000, "gen_ai.completion": 200_000} | dict.fromkeys(
    (
        "gen_ai.system",
        "gen_ai.operation.name",
        "gen_ai.request.model",
        "gen_ai.response.model",
        "llmobs.variant",
        "llmobs.run_id",
        "app.name",
        "app.route",
        "user.id",
        "tool.name",
        "error.type",
    ),
    256,
)
_BAD_CHARS = re.compile("[\x00\ud800-\udfff]")  # not storable in Postgres, and not valid UTF-8
_PSEUDONYM = re.compile(r"[0-9a-f]{16}")


def pseudonymous_user(user_id: str) -> str:
    """User ids are hashed in the SDK so the collector never stores the raw id: first 16 hex
    characters of SHA-256 of the raw id (the same in the Java SDK)."""
    return hashlib.sha256(user_id.encode("utf-8", "replace")).hexdigest()[:16]


def _clean(value: Any, limit: int, redactor: Redactor | None) -> tuple[str, int]:
    text, masked = _BAD_CHARS.sub("\ufffd", str(value)), 0
    if redactor is not None:
        text, masked = redactor.redact(text)
    return text[:limit], masked  # after the redaction: a cut through a card number would hide it from the pattern


def clean_text(value: Any, limit: int, redactor: Redactor | None) -> str:
    return _clean(value, limit, redactor)[0]


def _clean_value(name: str, value: Any, redactor: Redactor) -> Any:
    use = None if name in NOT_REDACTED else redactor
    if name == "user.id" and not _PSEUDONYM.fullmatch(str(value)):
        return pseudonymous_user(str(value))
    if name in _LIMITS:
        return clean_text(value, _LIMITS[name], use)
    if isinstance(value, list | tuple | set | frozenset):
        return [clean_text(v, MAX_ITEM_TEXT, use) for v in list(value)[:MAX_ITEMS]]
    if isinstance(value, bool):
        return value
    if isinstance(value, int | float):
        try:
            if math.isfinite(value):
                return value
        except OverflowError:
            pass
    return clean_text(value, MAX_TEXT, use)


def clean_attributes(attributes: dict[str, Any], redactor: Redactor, capture_content: bool) -> dict[str, Any]:
    cleaned: dict[str, Any] = {}
    counts: dict[str, int] = {}
    for name, value in attributes.items():
        if value is None or not (capture_content or name not in CONTENT_ATTRIBUTES):
            continue
        if name in COUNTERS:
            cleaned[name], counts[COUNTERS[name]] = _clean(value, _LIMITS[name], redactor)
        else:
            cleaned[name] = _clean_value(name, value, redactor)
    for counter, masked in counts.items():  # added to what the instrumented client masked before
        known = cleaned.get(counter)
        cleaned[counter] = masked + (known if isinstance(known, int) else 0)
    return cleaned


def _size(value: Any) -> int:
    return len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


def fit_span(span: dict[str, Any]) -> None:
    """Halve the largest attribute until the span is within the collector's size limit."""
    attributes = span["attributes"]
    for _ in range(64):
        if _size(span) <= MAX_SPAN_BYTES or not attributes:
            return
        name = max(attributes, key=lambda n: _size(attributes[n]))
        value = attributes[name]
        if isinstance(value, list) and len(value) > 1:
            attributes[name] = value[: len(value) // 2]
        elif isinstance(value, list) and value:
            attributes[name] = [value[0][: len(value[0]) // 2]]
        elif isinstance(value, str):
            attributes[name] = value[: len(value) // 2]
        else:
            return  # only small values: the collector names the reason
