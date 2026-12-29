# Author: Animesh Kumar Dubey

"""Chat model adapters over plain HTTP (no vendor SDKs)."""

from __future__ import annotations

from typing import Any, Protocol

import httpx

from .config import Settings


class ChatClient(Protocol):
    name: str

    def complete(self, system: str, user: str) -> str: ...


class LLMError(RuntimeError):
    """The model gave no usable answer: unreachable, an error status, a reply that is not
    what the API documents, cut off or declined."""


THINKING_ROOM = 16_000  # tokens on top of the answer's own, see AnthropicChat


def _post(client: httpx.Client, vendor: str, url: str, headers: dict, payload: dict) -> Any:
    try:
        resp = client.post(url, headers=headers, json=payload)
    except httpx.HTTPError as exc:
        raise LLMError(f"{vendor} request failed: {type(exc).__name__}: {exc}") from exc
    if resp.status_code != 200:
        raise LLMError(f"{vendor} returned HTTP {resp.status_code}: {resp.text[:200]}")
    try:
        return resp.json()
    except ValueError as exc:
        raise LLMError(f"{vendor} returned a body that is not JSON") from exc


class OpenAIChat:
    """OpenAI Chat Completions API."""

    def __init__(
        self,
        api_key: str,
        model: str = "gpt-4o-mini",
        base_url: str = "https://api.openai.com/v1",
        client: httpx.Client | None = None,
        timeout: float = 60.0,
    ) -> None:
        self.name = f"openai:{model}"
        self.model = model
        self._url = f"{base_url.rstrip('/')}/chat/completions"
        self._headers = {"Authorization": f"Bearer {api_key}"}
        self._client = client or httpx.Client(timeout=timeout)

    def complete(self, system: str, user: str) -> str:
        body = _post(self._client, "OpenAI", self._url, self._headers, {
            "model": self.model,
            "temperature": 0,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
        })
        try:
            choice = body["choices"][0]
            text, finish = choice["message"]["content"] or "", choice.get("finish_reason")
        except (KeyError, IndexError, TypeError, AttributeError) as exc:
            raise LLMError("unexpected OpenAI response shape") from exc
        if finish in {"length", "content_filter"}:
            raise LLMError(f"the reply of {self.model} was cut off ({finish})")
        return text


class AnthropicChat:
    """Anthropic Messages API.

    No ``temperature``: the current models refuse it with HTTP 400. They also think before
    they answer, and the thinking counts towards ``max_tokens``, so the limit sent leaves
    room for it.
    """

    URL = "https://api.anthropic.com/v1/messages"
    VERSION = "2023-06-01"

    def __init__(
        self,
        api_key: str,
        model: str = "claude-sonnet-5-5",
        client: httpx.Client | None = None,
        timeout: float = 60.0,
        max_tokens: int = 1024,
    ) -> None:
        self.name = f"anthropic:{model}"
        self.model = model
        self.max_tokens = max_tokens
        self._headers = {"x-api-key": api_key, "anthropic-version": self.VERSION}
        self._client = client or httpx.Client(timeout=timeout)

    def complete(self, system: str, user: str) -> str:
        body = _post(self._client, "Anthropic", self.URL, self._headers, {
            "model": self.model,
            "max_tokens": self.max_tokens + THINKING_ROOM,
            "system": system,
            "messages": [{"role": "user", "content": user}],
        })
        try:
            text = "".join(b.get("text", "") for b in body["content"] if b.get("type") == "text")
            stop_reason = body.get("stop_reason")
        except (KeyError, TypeError, AttributeError) as exc:
            raise LLMError("unexpected Anthropic response shape") from exc
        if stop_reason == "refusal":
            raise LLMError(f"{self.model} declined to answer")
        if stop_reason in {"max_tokens", "model_context_window_exceeded"}:
            raise LLMError(f"the reply of {self.model} was cut off ({stop_reason})")
        return text


def build_chat_client(settings: Settings, client: httpx.Client | None = None) -> ChatClient | None:
    """Return the configured chat client, or None for the offline stand-in answerer."""
    provider = settings.resolved_llm_provider()
    if provider == "openai":
        if not settings.openai_api_key:
            raise ValueError("LLM_PROVIDER=openai needs OPENAI_API_KEY")
        return OpenAIChat(settings.openai_api_key, settings.openai_model,
                          settings.openai_base_url, client, settings.http_timeout)
    if provider == "anthropic":
        if not settings.anthropic_api_key:
            raise ValueError("LLM_PROVIDER=anthropic needs ANTHROPIC_API_KEY")
        return AnthropicChat(settings.anthropic_api_key, settings.anthropic_model,
                             client, settings.http_timeout)
    return None
