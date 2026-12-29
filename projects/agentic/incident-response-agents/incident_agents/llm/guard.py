# Author: Animesh Kumar Dubey

"""Structured output: parse a model's JSON reply into a pydantic model, retry once, then give up.

The agents never act on free text. A final answer must be one JSON object that validates against
the agent's output model; if it does not, the model is told what was wrong and asked once more, and
if the second answer is also invalid the caller takes the safe path (escalate to a human).
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from typing import Any, TypeVar

from pydantic import BaseModel, ValidationError

from .base import ChatModel, Message, ModelReply

M = TypeVar("M", bound=BaseModel)
_SURROGATE = re.compile("[\ud800-\udfff]")

_FENCE = re.compile(r"```(?:json)?\s*(.*?)```", re.DOTALL)


class InvalidModelOutput(RuntimeError):
    def __init__(self, message: str, attempts: int) -> None:
        super().__init__(message)
        self.attempts = attempts


class ModelUnavailable(InvalidModelOutput):
    """The provider failed, refused or cut the answer off: no usable output either."""


class BudgetExhausted(InvalidModelOutput):
    """The run's budget ran out in the middle of a node."""


def extract_json(text: str) -> object:
    """The first JSON object in a reply (bare, or inside a ```json fence)."""
    candidates = [m.group(1) for m in _FENCE.finditer(text)] + [text]
    for candidate in candidates:
        start = candidate.find("{")
        while start != -1:
            depth = 0
            in_str = False
            escape = False
            for i in range(start, len(candidate)):
                ch = candidate[i]
                if in_str:
                    if escape:
                        escape = False
                    elif ch == "\\":
                        escape = True
                    elif ch == '"':
                        in_str = False
                elif ch == '"':
                    in_str = True
                elif ch == "{":
                    depth += 1
                elif ch == "}":
                    depth -= 1
                    if depth == 0:
                        try:
                            return json.loads(candidate[start : i + 1])
                        except json.JSONDecodeError:
                            break
            start = candidate.find("{", start + 1)
    raise ValueError("no JSON object found in the reply")


def scrub(value: Any) -> Any:
    """Model text with NUL characters and lone surrogates replaced: JSON can carry both, but
    PostgreSQL stores neither, and one of them in a checkpoint would stop the run for good."""
    if isinstance(value, str):
        return _SURROGATE.sub("\ufffd", value.replace("\x00", "\ufffd"))
    if isinstance(value, dict):
        return {scrub(k): scrub(v) for k, v in value.items()}
    if isinstance(value, list):
        return [scrub(v) for v in value]
    return value


def parse_reply(text: str, model_type: type[M]) -> M:
    value = scrub(extract_json(text))
    return model_type.model_validate(value)


def structured_call(
    model: ChatModel,
    messages: list[Message],
    model_type: type[M],
    *,
    on_reply: Callable[[ModelReply], None] | None = None,
    retries: int = 1,
) -> M:
    """Ask for a JSON answer of ``model_type``; one corrective retry, then InvalidModelOutput."""
    convo = list(messages)
    last_error = ""
    for attempt in range(1, retries + 2):
        reply = model.complete(convo)
        if on_reply:
            on_reply(reply)
        try:
            return parse_reply(reply.content, model_type)
        except (ValueError, ValidationError) as exc:
            last_error = _short_error(exc)
            if attempt > retries:
                break
            convo = convo + [
                Message("assistant", reply.content),
                Message(
                    "user",
                    "Your reply could not be used: "
                    + last_error
                    + ". Reply with exactly one JSON object that matches the requested "
                    "schema and nothing else.",
                ),
            ]
    raise InvalidModelOutput(f"invalid {model_type.__name__}: {last_error}", retries + 1)


def _short_error(exc: Exception) -> str:
    if isinstance(exc, ValidationError):
        parts = [
            f"{'.'.join(str(p) for p in e['loc']) or 'value'}: {e['msg']}" for e in exc.errors()[:4]
        ]
        return "; ".join(parts)
    return str(exc)[:300]
