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


def estimate_tokens(text: str) -> int:
    """Rough token count (4 characters per token) used when no model reports usage."""
    return math.ceil(len(text) / 4) if text else 0
