# Author: Animesh Kumar Dubey

"""LLM adapters over plain HTTP (httpx), sharing one provider-neutral message format.

Neutral messages:
  {"role": "user", "content": str}
  {"role": "assistant", "content": str, "tool_calls": [{"id", "name", "args"}]}   (tool_calls optional)
  {"role": "tool", "tool_call_id": str, "name": str, "content": str}
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol

import httpx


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


def _post(client: httpx.Client, url: str, headers: dict[str, str], body: dict[str, Any]) -> dict[str, Any]:
    try:
        resp = client.post(url, headers=headers, json=body)
    except httpx.HTTPError as exc:
        raise LLMError(f"request to {url} failed: {exc}") from exc
    if resp.status_code >= 400:
        raise LLMError(f"{url} returned HTTP {resp.status_code}: {resp.text[:200]}")
    try:
        return resp.json()
    except ValueError as exc:
        raise LLMError(f"{url} returned a non-JSON body") from exc


class OpenAIChat:
    """OpenAI Chat Completions API."""

    def __init__(self, api_key: str, model: str = "gpt-4o-mini", base_url: str = "https://api.openai.com/v1",
                 timeout: float = 60.0, transport: httpx.BaseTransport | None = None):
        self.api_key, self.model, self.base_url = api_key, model, base_url.rstrip("/")
        self.label = f"openai:{model}"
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
            msg = data["choices"][0]["message"]
            calls = [
                LLMToolCall(c["id"], c["function"]["name"], json.loads(c["function"]["arguments"] or "{}"))
                for c in msg.get("tool_calls") or []
            ]
        except (KeyError, IndexError, TypeError, json.JSONDecodeError) as exc:
            raise LLMError(f"unexpected OpenAI response shape: {exc}") from exc
        usage = data.get("usage") or {}
        return LLMResponse(msg.get("content") or "", calls,
                           usage.get("prompt_tokens", 0), usage.get("completion_tokens", 0))


class AnthropicMessages:
    """Anthropic Messages API."""

    def __init__(self, api_key: str, model: str = "claude-sonnet-5-5", base_url: str = "https://api.anthropic.com",
                 timeout: float = 60.0, transport: httpx.BaseTransport | None = None):
        self.api_key, self.model, self.base_url = api_key, model, base_url.rstrip("/")
        self.label = f"anthropic:{model}"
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
            "max_tokens": max_tokens,
            "temperature": temperature,
            "messages": self.to_messages(messages),
        }
        if system:
            body["system"] = system
        if tools:
            body["tools"] = [{"name": t.name, "description": t.description, "input_schema": t.parameters}
                             for t in tools]
        headers = {"x-api-key": self.api_key, "anthropic-version": "2023-06-01"}
        data = _post(self._client, f"{self.base_url}/v1/messages", headers, body)
        try:
            blocks = data["content"]
            text = "".join(b["text"] for b in blocks if b["type"] == "text")
            calls = [LLMToolCall(b["id"], b["name"], b.get("input") or {}) for b in blocks if b["type"] == "tool_use"]
        except (KeyError, TypeError) as exc:
            raise LLMError(f"unexpected Anthropic response shape: {exc}") from exc
        usage = data.get("usage") or {}
        return LLMResponse(text, calls, usage.get("input_tokens", 0), usage.get("output_tokens", 0))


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
                          env.get("OPENAI_BASE_URL") or "https://api.openai.com/v1", timeout, transport)
    if provider == "anthropic":
        if not env.get("ANTHROPIC_API_KEY"):
            raise LLMError("LLM provider anthropic needs ANTHROPIC_API_KEY")
        return AnthropicMessages(env["ANTHROPIC_API_KEY"], env.get("ANTHROPIC_MODEL") or "claude-sonnet-5-5",
                                 env.get("ANTHROPIC_BASE_URL") or "https://api.anthropic.com", timeout, transport)
    return None
