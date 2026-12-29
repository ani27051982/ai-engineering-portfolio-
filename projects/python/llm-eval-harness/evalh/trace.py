# Author: Animesh Kumar Dubey

"""What one agent run produced: final output, messages, tool calls, latency and tokens."""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass
class ToolCall:
    name: str
    args: dict[str, Any]
    result: Any = None
    error: str | None = None


@dataclass
class Trace:
    output: str = ""
    messages: list[dict[str, Any]] = field(default_factory=list)
    tool_calls: list[ToolCall] = field(default_factory=list)
    latency_ms: float = 0.0
    input_tokens: int = 0
    output_tokens: int = 0
    tokens_estimated: bool = False
    error: str | None = None

    @property
    def total_tokens(self) -> int:
        return self.input_tokens + self.output_tokens

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["total_tokens"] = self.total_tokens
        return data


def storable(value: Any) -> Any:
    """The same value with only what UTF-8, JSON and Postgres can hold.

    An agent's answer can contain a NUL character, half a surrogate pair or NaN. None of them survives the
    way to Kafka, Postgres and the reports, so they are replaced: U+FFFD for the characters, text for NaN.
    """
    if isinstance(value, str):
        text = value.replace("\x00", "\ufffd")
        try:
            text.encode("utf-8")
        except UnicodeEncodeError:
            text = "".join("\ufffd" if "\ud800" <= ch <= "\udfff" else ch for ch in text)
        return text
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, dict):
        return {storable(str(k)): storable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [storable(v) for v in value]
    return value


def estimate_tokens(text: str) -> int:
    """Rough token count (4 characters per token) used when no model reports usage."""
    return math.ceil(len(text) / 4) if text else 0
