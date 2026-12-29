# Author: Animesh Kumar Dubey

"""Provider-neutral chat types: messages with tool calls, tool specs, replies with token usage."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol

Role = Literal["system", "user", "assistant", "tool"]


@dataclass
class ToolCall:
    id: str
    name: str
    arguments: dict[str, Any]
    raw_arguments: str | None = None  # set when the model sent arguments that were not JSON


@dataclass
class Message:
    role: Role
    content: str = ""
    tool_calls: list[ToolCall] = field(default_factory=list)
    tool_call_id: str | None = None
    name: str | None = None
    # the assistant turn exactly as the provider sent it, to be sent back unchanged (Anthropic
    # thinking blocks must be); adapters of other providers ignore it
    provider_content: list[dict[str, Any]] | None = None


@dataclass(frozen=True)
class ToolSpec:
    name: str
    description: str
    parameters: dict[str, Any]


@dataclass
class Usage:
    input_tokens: int = 0
    output_tokens: int = 0
    estimated: bool = False


@dataclass
class ModelReply:
    content: str
    tool_calls: list[ToolCall]
    usage: Usage
    model: str
    stop_reason: str | None = None
    provider_content: list[dict[str, Any]] | None = None


class ChatModel(Protocol):
    name: str

    def complete(
        self, messages: list[Message], tools: list[ToolSpec] | None = None
    ) -> ModelReply: ...


class LLMError(RuntimeError):
    """The provider could not be reached or answered with an error after retries."""


def parse_arguments(raw: str | dict[str, Any] | None) -> tuple[dict[str, Any], str | None]:
    """Tool arguments as a dict; invalid JSON keeps the raw text so validation can report it."""
    if raw is None or raw == "":
        return {}, None
    if isinstance(raw, dict):
        return raw, None
    try:
        value = json.loads(raw)
    except json.JSONDecodeError:
        return {}, raw
    if not isinstance(value, dict):
        return {}, raw
    return value, None


def estimate_tokens(text: str) -> int:
    """Rough token count (four characters per token) for the stand-in, which has no tokenizer."""
    return max(1, len(text) // 4)
