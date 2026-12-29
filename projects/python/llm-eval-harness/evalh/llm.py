# Author: Animesh Kumar Dubey

"""LLM adapters over plain HTTP (httpx), sharing one provider-neutral message format.

An answer that was refused or cut off arrives with HTTP 200 too. It is an LLMError here, never an empty
text: an empty text would pass every "must not say" check. Overloads (HTTP 429, 5xx) are tried again twice.

Current Claude models refuse sampling parameters such as `temperature` with HTTP 400, so the Anthropic
adapter sends none. They think before they answer; thinking counts towards `max_tokens`, so the limit sent
leaves room for it, and its blocks go back unchanged with the rest of the assistant turn.

Neutral messages:
  {"role": "user", "content": str}
  {"role": "assistant", "content": str, "tool_calls": [{"id", "name", "args"}]}   (tool_calls optional;
      "provider_content" optional: the turn's own content blocks, for the provider that wrote them)
  {"role": "tool", "tool_call_id": str, "name": str, "content": str}
"""

from __future__ import annotations

import json
import os
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol
from urllib.parse import urlsplit

import httpx

from .trace import estimate_tokens

RETRY_STATUS = (408, 409, 429, 500, 502, 503, 504, 529)
RETRY_DELAYS_S = (0.5, 1.5)
MAX_RETRY_AFTER_S = 10.0
THINKING_ROOM = 16_000  # Anthropic: tokens on top of the answer's own


class LLMError(Exception):
    """A provider call failed or returned something unusable."""


@dataclass
class ToolSpec:
    name: str
    description: str
    parameters: dict[str, Any]


@dataclass
class LLMToolCall:
    id: str
    name: str
    args: dict[str, Any]


@dataclass
class LLMResponse:
    text: str
    tool_calls: list[LLMToolCall] = field(default_factory=list)
    input_tokens: int = 0
    output_tokens: int = 0
    estimated: bool = False
    provider_content: list[dict[str, Any]] | None = None


class LLM(Protocol):
    label: str

    def complete(
        self,
        system: str,
        messages: list[dict[str, Any]],
        tools: list[ToolSpec] | None = None,
        *,
        temperature: float = 0.0,
        seed: int | None = None,
        max_tokens: int = 800,
    ) -> LLMResponse: ...


def _retry_delay(resp: httpx.Response, default: float) -> float:
    try:
        return min(MAX_RETRY_AFTER_S, max(default, float(resp.headers["retry-after"])))
    except (KeyError, ValueError):  # no header, or a date
        return default


def _post(client: httpx.Client, url: str, headers: dict[str, str], body: dict[str, Any],
          sleep: Callable[[float], None] = time.sleep) -> dict[str, Any]:
    for delay in (*RETRY_DELAYS_S, None):
        try:
            resp = client.post(url, headers=headers, json=body)
        except (httpx.HTTPError, UnicodeEncodeError) as exc:  # not tried again: a timeout has cost a minute already
            raise LLMError(f"request to {url} failed: {type(exc).__name__}: {exc}") from exc
        if resp.status_code not in RETRY_STATUS or delay is None:
            break
        sleep(_retry_delay(resp, delay))
    if resp.status_code >= 400:
        raise LLMError(f"{url} returned HTTP {resp.status_code}: {resp.text[:200]}")
    try:
        data = resp.json()
    except (ValueError, RecursionError) as exc:
        raise LLMError(f"{url} returned a non-JSON body") from exc
    if not isinstance(data, dict):
        raise LLMError(f"{url} returned JSON that is not an object")
    return data


def _label(provider: str, model: str, base_url: str, default_url: str) -> str:
    """provider:model, plus the server when it is not the provider's own: the same model name on another
    server is another judge, for the reports and for the judge cache. Never the user name or password of a URL."""
    if base_url == default_url:
        return f"{provider}:{model}"
    parts = urlsplit(base_url)
    return f"{provider}:{model} at {parts.netloc.rpartition('@')[2]}{parts.path}"


def _usage(data: dict[str, Any], keys: tuple[str, str], sent: dict[str, Any], text: str) -> tuple[int, int, bool]:
    """Input and output tokens, and whether they are estimates because the server reported none."""
    usage = data.get("usage")
    counts = [usage.get(k) for k in keys] if isinstance(usage, dict) else []
    if len(counts) == 2 and all(isinstance(n, int) and n >= 0 for n in counts):
        return counts[0], counts[1], False
    return estimate_tokens(sent.get("system", "") + json.dumps(sent["messages"])), estimate_tokens(text), True


class OpenAIChat:
    """OpenAI Chat Completions API."""

    URL = "https://api.openai.com/v1"
    NO_ANSWER = {"length": "the answer was cut off at max_tokens", "content_filter": "the answer was withheld"}

    def __init__(self, api_key: str, model: str = "gpt-4o-mini", base_url: str = URL,
                 timeout: float = 60.0, transport: httpx.BaseTransport | None = None):
        self.api_key, self.model, self.base_url = api_key, model, base_url.rstrip("/")
        self.label = _label("openai", model, self.base_url, self.URL)
        self._client = httpx.Client(timeout=timeout, transport=transport)

    @staticmethod
    def to_messages(system: str, messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = [{"role": "system", "content": system}] if system else []
        for m in messages:
            if m["role"] == "tool":
                out.append({"role": "tool", "tool_call_id": m["tool_call_id"], "content": m["content"]})
            elif m["role"] == "assistant" and m.get("tool_calls"):
                out.append({
                    "role": "assistant",
                    "content": m.get("content") or None,
                    "tool_calls": [
                        {"id": c["id"], "type": "function",
                         "function": {"name": c["name"], "arguments": json.dumps(c["args"])}}
                        for c in m["tool_calls"]
                    ],
                })
            else:
                out.append({"role": m["role"], "content": m["content"]})
        return out

    def complete(self, system, messages, tools=None, *, temperature=0.0, seed=None, max_tokens=800):
        body: dict[str, Any] = {
            "model": self.model,
            "messages": self.to_messages(system, messages),
            "temperature": temperature,
            "max_tokens": max_tokens,
        }
        if seed is not None:
            body["seed"] = seed
        if tools:
            body["tools"] = [
                {"type": "function", "function": {"name": t.name, "description": t.description,
                                                  "parameters": t.parameters}}
                for t in tools
            ]
        data = _post(self._client, f"{self.base_url}/chat/completions",
                     {"Authorization": f"Bearer {self.api_key}"}, body)
        try:
            choice = data["choices"][0]
            finish, msg = choice.get("finish_reason"), choice["message"]
            if finish in self.NO_ANSWER:
                raise LLMError(f"{self.label}: {self.NO_ANSWER[finish]} (finish_reason {finish})")
            if msg.get("refusal"):
                raise LLMError(f"{self.label}: the model declined to answer")
            calls = [
                LLMToolCall(c["id"], c["function"]["name"], _args(json.loads(c["function"]["arguments"] or "{}")))
                for c in msg.get("tool_calls") or []
            ]
            text = _text(msg.get("content"))
        except (KeyError, IndexError, TypeError, AttributeError, ValueError, RecursionError) as exc:
            raise LLMError(f"unexpected OpenAI response shape: {exc}") from exc
        if not text and not calls:
            raise LLMError(f"{self.label}: the answer is empty")
        return LLMResponse(text, calls, *_usage(data, ("prompt_tokens", "completion_tokens"), body, text))


def _args(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError("tool arguments are not a JSON object")
    return value


def _text(value: Any) -> str:
    if value is not None and not isinstance(value, str):
        raise TypeError("the content is not a string")
    return value or ""


class AnthropicMessages:
    """Anthropic Messages API."""

    URL = "https://api.anthropic.com"
    NO_ANSWER = {
        "refusal": "the model declined to answer",
        "max_tokens": "the answer was cut off at max_tokens",
        "model_context_window_exceeded": "the conversation no longer fits the context window",
    }

    def __init__(self, api_key: str, model: str = "claude-sonnet-5-5", base_url: str = URL,
                 timeout: float = 60.0, transport: httpx.BaseTransport | None = None):
        self.api_key, self.model, self.base_url = api_key, model, base_url.rstrip("/")
        self.label = _label("anthropic", model, self.base_url, self.URL)
        self._client = httpx.Client(timeout=timeout, transport=transport)

    @staticmethod
    def to_messages(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for m in messages:
            if m["role"] == "tool":
                block = {"type": "tool_result", "tool_use_id": m["tool_call_id"], "content": m["content"]}
                # consecutive tool results travel together in one user turn
                if out and out[-1]["role"] == "user" and isinstance(out[-1]["content"], list):
                    out[-1]["content"].append(block)
                else:
                    out.append({"role": "user", "content": [block]})
            elif m["role"] == "assistant" and m.get("provider_content"):
                out.append({"role": "assistant", "content": m["provider_content"]})
            elif m["role"] == "assistant" and m.get("tool_calls"):
                blocks: list[dict[str, Any]] = [{"type": "text", "text": m["content"]}] if m.get("content") else []
                blocks += [{"type": "tool_use", "id": c["id"], "name": c["name"], "input": c["args"]}
                           for c in m["tool_calls"]]
                out.append({"role": "assistant", "content": blocks})
            else:
                out.append({"role": m["role"], "content": m["content"]})
        return out

    def complete(self, system, messages, tools=None, *, temperature=0.0, seed=None, max_tokens=800):
        body: dict[str, Any] = {
            "model": self.model,
            "max_tokens": max_tokens + THINKING_ROOM,
            "messages": self.to_messages(messages),
        }
        if system:
            body["system"] = system
        if tools:
            body["tools"] = [{"name": t.name, "description": t.description, "input_schema": t.parameters}
                             for t in tools]
        headers = {"x-api-key": self.api_key, "anthropic-version": "2023-06-01"}
        data = _post(self._client, f"{self.base_url}/v1/messages", headers, body)
        stop = data.get("stop_reason")
        if stop in self.NO_ANSWER:
            raise LLMError(f"{self.label}: {self.NO_ANSWER[stop]} (stop_reason {stop})")
        try:
            blocks = data["content"]
            text = "".join(b["text"] for b in blocks if b["type"] == "text")
            calls = [LLMToolCall(b["id"], b["name"], _args(b.get("input") or {}))
                     for b in blocks if b["type"] == "tool_use"]
        except (KeyError, TypeError, ValueError) as exc:
            raise LLMError(f"unexpected Anthropic response shape: {exc}") from exc
        if calls and stop not in (None, "tool_use"):
            raise LLMError(f"{self.label}: tool calls with stop_reason {stop}")
        if not text and not calls:
            raise LLMError(f"{self.label}: the answer is empty")
        return LLMResponse(text, calls, *_usage(data, ("input_tokens", "output_tokens"), body, text),
                           provider_content=blocks)


PROVIDERS = ("stub", "openai", "anthropic")


def resolve_provider(env: Mapping[str, str] | None = None, var: str = "LLM_PROVIDER") -> str:
    """Explicit choice wins; otherwise anthropic if its key is set, then openai, then stub."""
    env = os.environ if env is None else env
    choice = (env.get(var) or "").strip().lower()
    if choice:
        if choice not in PROVIDERS:
            raise LLMError(f"{var} must be one of {', '.join(PROVIDERS)}, got '{choice}'")
        return choice
    if env.get("ANTHROPIC_API_KEY"):
        return "anthropic"
    if env.get("OPENAI_API_KEY"):
        return "openai"
    return "stub"


def make_llm(provider: str, env: Mapping[str, str] | None = None,
             transport: httpx.BaseTransport | None = None) -> LLM | None:
    """Return a real adapter, or None for the stub provider (callers then use their stand-in)."""
    env = os.environ if env is None else env
    timeout = float(env.get("LLM_TIMEOUT_S", "60"))
    if provider == "openai":
        if not env.get("OPENAI_API_KEY"):
            raise LLMError("LLM provider openai needs OPENAI_API_KEY")
        return OpenAIChat(env["OPENAI_API_KEY"], env.get("OPENAI_MODEL") or "gpt-4o-mini",
                          env.get("OPENAI_BASE_URL") or OpenAIChat.URL, timeout, transport)
    if provider == "anthropic":
        if not env.get("ANTHROPIC_API_KEY"):
            raise LLMError("LLM provider anthropic needs ANTHROPIC_API_KEY")
        return AnthropicMessages(env["ANTHROPIC_API_KEY"], env.get("ANTHROPIC_MODEL") or "claude-sonnet-5-5",
                                 env.get("ANTHROPIC_BASE_URL") or AnthropicMessages.URL, timeout, transport)
    return None
