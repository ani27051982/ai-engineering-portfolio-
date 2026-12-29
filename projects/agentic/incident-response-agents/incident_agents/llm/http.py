# Author: Animesh Kumar Dubey

"""OpenAI Chat Completions and Anthropic Messages adapters over plain httpx, with tool calling.

Both adapters retry on timeouts, connection errors, HTTP 429 and 5xx (exponential backoff, honouring
``Retry-After``), report token usage from the response, and map the provider's tool call format to
``ToolCall``. No vendor SDK is used; the tests run them against respx mocks.

Current Claude models refuse sampling parameters (``temperature``) and think before they answer.
Thinking counts against ``max_tokens``, its blocks go back to the API unchanged with the rest of the
assistant turn, and a tool call only counts when the model stopped to have it run.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from typing import Any

import httpx

from .base import LLMError, Message, ModelReply, ToolCall, ToolSpec, Usage, parse_arguments

RETRY_STATUS = {408, 409, 429, 500, 502, 503, 504, 529}


class _HttpModel:
    def __init__(
        self,
        *,
        url: str,
        headers: dict[str, str],
        model: str,
        timeout: float,
        max_retries: int,
        client: httpx.Client | None,
        sleep: Callable[[float], None] | None,
    ) -> None:
        self.model = model
        self._url = url
        self._headers = headers
        self._client = client or httpx.Client(timeout=timeout)
        self._max_retries = max_retries
        self._sleep = sleep or time.sleep
        self.calls = 0
        self.retries = 0

    def _post(self, body: dict[str, Any]) -> dict[str, Any]:
        attempt = 0
        while True:
            attempt += 1
            self.calls += 1
            try:
                resp = self._client.post(self._url, headers=self._headers, json=body)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                if attempt > self._max_retries:
                    raise LLMError(
                        f"{self.name}: {type(exc).__name__} after {attempt} attempts"
                    ) from exc
                self.retries += 1
                self._sleep(min(8.0, 0.5 * 2 ** (attempt - 1)))
                continue
            if resp.status_code == 200:
                try:
                    return resp.json()
                except ValueError as exc:
                    raise LLMError(f"{self.name}: response is not JSON") from exc
            if resp.status_code in RETRY_STATUS and attempt <= self._max_retries:
                self.retries += 1
                self._sleep(_retry_after(resp) or min(8.0, 0.5 * 2 ** (attempt - 1)))
                continue
            raise LLMError(f"{self.name}: HTTP {resp.status_code}: {resp.text[:200]}")

    name = "http"


def _retry_after(resp: httpx.Response) -> float | None:
    value = resp.headers.get("retry-after")
    if not value:
        return None
    try:
        return min(30.0, max(0.0, float(value)))
    except ValueError:
        return None


class OpenAIChatModel(_HttpModel):
    def __init__(
        self,
        api_key: str,
        model: str = "gpt-4o-mini",
        base_url: str = "https://api.openai.com/v1",
        *,
        timeout: float = 60.0,
        max_retries: int = 2,
        client: httpx.Client | None = None,
        sleep: Callable[[float], None] | None = None,
    ) -> None:
        super().__init__(
            url=f"{base_url.rstrip('/')}/chat/completions",
            headers={"Authorization": f"Bearer {api_key}"},
            model=model,
            timeout=timeout,
            max_retries=max_retries,
            client=client,
            sleep=sleep,
        )
        self.name = f"openai:{model}"

    @staticmethod
    def to_wire(messages: list[Message]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for m in messages:
            if m.role == "tool":
                out.append({"role": "tool", "tool_call_id": m.tool_call_id, "content": m.content})
            elif m.role == "assistant" and m.tool_calls:
                out.append(
                    {
                        "role": "assistant",
                        "content": m.content or None,
                        "tool_calls": [
                            {
                                "id": c.id,
                                "type": "function",
                                "function": {
                                    "name": c.name,
                                    "arguments": c.raw_arguments
                                    if c.raw_arguments is not None
                                    else json.dumps(c.arguments),
                                },
                            }
                            for c in m.tool_calls
                        ],
                    }
                )
            else:
                out.append({"role": m.role, "content": m.content})
        return out

    def complete(self, messages: list[Message], tools: list[ToolSpec] | None = None) -> ModelReply:
        body: dict[str, Any] = {
            "model": self.model,
            "temperature": 0,
            "messages": self.to_wire(messages),
        }
        if tools:
            body["tools"] = [
                {
                    "type": "function",
                    "function": {
                        "name": t.name,
                        "description": t.description,
                        "parameters": t.parameters,
                    },
                }
                for t in tools
            ]
            body["tool_choice"] = "auto"
        data = self._post(body)
        try:
            choice = data["choices"][0]
            msg = choice["message"]
        except (KeyError, IndexError, TypeError) as exc:
            raise LLMError("unexpected OpenAI response shape") from exc
        calls = []
        for i, tc in enumerate(msg.get("tool_calls") or []):
            fn = tc.get("function", {})
            args, raw = parse_arguments(fn.get("arguments"))
            calls.append(
                ToolCall(
                    id=tc.get("id") or f"call_{i}",
                    name=fn.get("name", ""),
                    arguments=args,
                    raw_arguments=raw,
                )
            )
        usage = data.get("usage") or {}
        return ModelReply(
            content=msg.get("content") or "",
            tool_calls=calls,
            usage=Usage(int(usage.get("prompt_tokens", 0)), int(usage.get("completion_tokens", 0))),
            model=data.get("model", self.model),
            stop_reason=choice.get("finish_reason"),
        )


# HTTP 200, but the answer is missing or cut off: a tool call in it may be incomplete
_NO_ANSWER = {
    "refusal": "the model declined to answer",
    "max_tokens": "the answer was cut off at max_tokens",
    "model_context_window_exceeded": "the conversation no longer fits the context window",
}


class AnthropicChatModel(_HttpModel):
    VERSION = "2023-06-01"

    def __init__(
        self,
        api_key: str,
        model: str = "claude-sonnet-5-5",
        base_url: str = "https://api.anthropic.com/v1",
        *,
        timeout: float = 60.0,
        max_retries: int = 2,
        max_tokens: int = 16_000,
        client: httpx.Client | None = None,
        sleep: Callable[[float], None] | None = None,
    ) -> None:
        super().__init__(
            url=f"{base_url.rstrip('/')}/messages",
            headers={"x-api-key": api_key, "anthropic-version": self.VERSION},
            model=model,
            timeout=timeout,
            max_retries=max_retries,
            client=client,
            sleep=sleep,
        )
        self.name = f"anthropic:{model}"
        self.max_tokens = max_tokens

    @staticmethod
    def to_wire(messages: list[Message]) -> tuple[str, list[dict[str, Any]]]:
        system = "\n\n".join(m.content for m in messages if m.role == "system")
        out: list[dict[str, Any]] = []
        for m in messages:
            if m.role == "system":
                continue
            if m.role == "tool":
                block = {"type": "tool_result", "tool_use_id": m.tool_call_id, "content": m.content}
                # consecutive tool results go back in one user turn
                if (
                    out
                    and out[-1]["role"] == "user"
                    and isinstance(out[-1]["content"], list)
                    and out[-1]["content"]
                    and out[-1]["content"][0].get("type") == "tool_result"
                ):
                    out[-1]["content"].append(block)
                else:
                    out.append({"role": "user", "content": [block]})
            elif m.role == "assistant" and m.provider_content:
                out.append({"role": "assistant", "content": m.provider_content})
            elif m.role == "assistant" and m.tool_calls:
                blocks: list[dict[str, Any]] = []
                if m.content:
                    blocks.append({"type": "text", "text": m.content})
                blocks += [
                    {"type": "tool_use", "id": c.id, "name": c.name, "input": c.arguments}
                    for c in m.tool_calls
                ]
                out.append({"role": "assistant", "content": blocks})
            else:
                out.append({"role": m.role, "content": m.content})
        return system, out

    def complete(self, messages: list[Message], tools: list[ToolSpec] | None = None) -> ModelReply:
        system, wire = self.to_wire(messages)
        body: dict[str, Any] = {
            "model": self.model,
            "max_tokens": self.max_tokens,
            "messages": wire,
        }
        if system:
            body["system"] = system
        if tools:
            body["tools"] = [
                {"name": t.name, "description": t.description, "input_schema": t.parameters}
                for t in tools
            ]
        data = self._post(body)
        if not isinstance(data.get("content"), list):
            raise LLMError("unexpected Anthropic response shape")
        stop_reason = data.get("stop_reason")
        if stop_reason in _NO_ANSWER:
            raise LLMError(f"{self.name}: {_NO_ANSWER[stop_reason]} (stop_reason {stop_reason})")
        text, calls = [], []
        for block in data["content"]:
            if block.get("type") == "text":
                text.append(block.get("text", ""))
            elif block.get("type") == "tool_use":
                args, raw = parse_arguments(block.get("input"))
                calls.append(
                    ToolCall(
                        id=block.get("id", ""),
                        name=block.get("name", ""),
                        arguments=args,
                        raw_arguments=raw,
                    )
                )
        if calls and stop_reason not in {None, "tool_use"}:
            raise LLMError(f"{self.name}: tool calls with stop_reason {stop_reason}")
        usage = data.get("usage") or {}
        return ModelReply(
            content="".join(text),
            tool_calls=calls,
            usage=Usage(int(usage.get("input_tokens", 0)), int(usage.get("output_tokens", 0))),
            model=data.get("model", self.model),
            stop_reason=stop_reason,
            provider_content=data["content"],
        )
