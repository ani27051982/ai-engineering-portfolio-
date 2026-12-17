# LLM provider interface and the real adapters (OpenAI Chat Completions, Anthropic Messages)
# over plain HTTP with httpx. The adapters are only used when OPENAI_API_KEY or
# ANTHROPIC_API_KEY is set; tests run them against httpx.MockTransport. The offline stand-in
# (llmobs.standin) implements the same interface.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol

import httpx


@dataclass(frozen=True)
class ChatRequest:
    prompt: str
    model: str
    system: str | None = None
    max_tokens: int = 512
    temperature: float = 0.0
    # Knobs only the offline stand-in reads (nonce, scenario incidents); real adapters ignore them.
    options: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ChatResult:
    text: str
    input_tokens: int
    output_tokens: int
    response_model: str
    finish_reason: str = "stop"
    tokens_estimated: bool = False


class ProviderError(Exception):
    """A failed provider call; error_type becomes the span's error.type."""

    def __init__(self, message: str, error_type: str = "provider_error", status_code: int | None = None) -> None:
        super().__init__(message)
        self.error_type = error_type
        self.status_code = status_code


class LLMProvider(Protocol):
    system: str  # gen_ai.system value: openai, anthropic, standin

    def complete(self, request: ChatRequest) -> ChatResult: ...


def _error_type(status: int) -> str:
    if status == 429:
        return "rate_limit"
    if status in (401, 403):
        return "auth"
    if status >= 500:
        return "server_error"
    return "bad_request"


class OpenAIProvider:
    system = "openai"

    def __init__(
        self,
        api_key: str,
        *,
        base_url: str = "https://api.openai.com",
        timeout: float = 30.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._client = httpx.Client(
            base_url=base_url, timeout=timeout, transport=transport, headers={"Authorization": f"Bearer {api_key}"}
        )

    def complete(self, request: ChatRequest) -> ChatResult:
        messages = []
        if request.system:
            messages.append({"role": "system", "content": request.system})
        messages.append({"role": "user", "content": request.prompt})
        body = {
            "model": request.model,
            "messages": messages,
            "max_tokens": request.max_tokens,
            "temperature": request.temperature,
        }
        try:
            response = self._client.post("/v1/chat/completions", json=body)
        except httpx.HTTPError as exc:
            raise ProviderError(f"openai unreachable: {exc}", "connection") from exc
        if response.status_code != 200:
            raise ProviderError(
                f"openai answered {response.status_code}", _error_type(response.status_code), response.status_code
            )
        data = response.json()
        choice = data["choices"][0]
        usage = data.get("usage") or {}
        return ChatResult(
            text=choice["message"].get("content") or "",
            input_tokens=int(usage.get("prompt_tokens", 0)),
            output_tokens=int(usage.get("completion_tokens", 0)),
            response_model=data.get("model", request.model),
            finish_reason=choice.get("finish_reason") or "stop",
        )


class AnthropicProvider:
    system = "anthropic"

    def __init__(
        self,
        api_key: str,
        *,
        base_url: str = "https://api.anthropic.com",
        timeout: float = 30.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._client = httpx.Client(
            base_url=base_url,
            timeout=timeout,
            transport=transport,
            headers={"x-api-key": api_key, "anthropic-version": "2023-06-01"},
        )

    def complete(self, request: ChatRequest) -> ChatResult:
        body: dict[str, Any] = {
            "model": request.model,
            "max_tokens": request.max_tokens,
            "temperature": request.temperature,
            "messages": [{"role": "user", "content": request.prompt}],
        }
        if request.system:
            body["system"] = request.system
        try:
            response = self._client.post("/v1/messages", json=body)
        except httpx.HTTPError as exc:
            raise ProviderError(f"anthropic unreachable: {exc}", "connection") from exc
        if response.status_code != 200:
            raise ProviderError(
                f"anthropic answered {response.status_code}", _error_type(response.status_code), response.status_code
            )
        data = response.json()
        text = "".join(block.get("text", "") for block in data.get("content", []) if block.get("type") == "text")
        usage = data.get("usage") or {}
        return ChatResult(
            text=text,
            input_tokens=int(usage.get("input_tokens", 0)),
            output_tokens=int(usage.get("output_tokens", 0)),
            response_model=data.get("model", request.model),
            finish_reason=data.get("stop_reason") or "end_turn",
        )
