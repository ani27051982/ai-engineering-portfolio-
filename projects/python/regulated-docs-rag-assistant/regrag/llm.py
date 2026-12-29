# Chat adapters for OpenAI Chat Completions and Anthropic Messages over plain HTTP (httpx), used
# only when an API key is set; tests drive them through a mocked transport.
#
# Author: Animesh Kumar Dubey

"""Minimal chat clients. They return the model's text; parsing and validation happen in
``regrag.generate`` so a malformed reply becomes a refusal, never an answer."""

from __future__ import annotations

from typing import Protocol

import httpx


class LLMError(RuntimeError):
    """The model call failed (transport, HTTP status or response shape)."""


class ChatModel(Protocol):
    name: str

    def complete(self, system: str, user: str) -> str: ...


class OpenAIChat:
    def __init__(self, api_key: str, model: str = "gpt-4o-mini", base_url: str = "https://api.openai.com/v1",
                 timeout: float = 60.0, transport: httpx.BaseTransport | None = None) -> None:
        self.name = f"openai:{model}"
        self.model = model
        self._client = httpx.Client(base_url=base_url, timeout=timeout, transport=transport,
                                    headers={"Authorization": f"Bearer {api_key}"})

    def complete(self, system: str, user: str) -> str:
        body = {
            "model": self.model,
            "temperature": 0,
            "response_format": {"type": "json_object"},
            "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
        }
        try:
            r = self._client.post("/chat/completions", json=body)
        except httpx.HTTPError as exc:
            raise LLMError(f"OpenAI request failed: {type(exc).__name__}") from exc
        if r.status_code != 200:
            raise LLMError(f"OpenAI returned HTTP {r.status_code}")
        try:
            return r.json()["choices"][0]["message"]["content"] or ""
        except (KeyError, IndexError, TypeError, ValueError) as exc:
            raise LLMError("malformed OpenAI response") from exc


class AnthropicChat:
    """``temperature`` is left out because current models refuse it with HTTP 400. ``max_tokens``
    also has to cover the model's thinking, which is on by default."""

    def __init__(self, api_key: str, model: str = "claude-sonnet-5-5", base_url: str = "https://api.anthropic.com",
                 timeout: float = 60.0, transport: httpx.BaseTransport | None = None, max_tokens: int = 8000) -> None:
        self.name = f"anthropic:{model}"
        self.model = model
        self.max_tokens = max_tokens
        self._client = httpx.Client(base_url=base_url, timeout=timeout, transport=transport,
                                    headers={"x-api-key": api_key, "anthropic-version": "2023-06-01"})

    def complete(self, system: str, user: str) -> str:
        body = {
            "model": self.model,
            "max_tokens": self.max_tokens,
            "system": system,
            "messages": [{"role": "user", "content": user}],
        }
        try:
            r = self._client.post("/v1/messages", json=body)
        except httpx.HTTPError as exc:
            raise LLMError(f"Anthropic request failed: {type(exc).__name__}") from exc
        if r.status_code != 200:
            raise LLMError(f"Anthropic returned HTTP {r.status_code}")
        try:
            reply = r.json()
            text = "".join(b.get("text", "") for b in reply["content"] if b.get("type") == "text")
            reason = str(reply.get("stop_reason"))
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise LLMError("malformed Anthropic response") from exc
        # a refusal, or a reply cut off by max_tokens, is not an answer even when some text came
        if reason in ("refusal", "max_tokens") or not text.strip():
            raise LLMError(f"Anthropic gave no usable text (stop_reason {reason[:40]})")
        return text
