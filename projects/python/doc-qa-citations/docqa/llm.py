# Author: Animesh Kumar Dubey

"""Chat model adapters over plain HTTP (no vendor SDKs)."""

from __future__ import annotations

from typing import Protocol

import httpx

from .config import Settings


class ChatClient(Protocol):
    name: str

    def complete(self, system: str, user: str) -> str: ...


class LLMError(RuntimeError):
    pass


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
        resp = self._client.post(
            self._url,
            headers=self._headers,
            json={
                "model": self.model,
                "temperature": 0,
                "messages": [
                    {"role": "system", "content": system},
                    {"role": "user", "content": user},
                ],
            },
        )
        if resp.status_code != 200:
            raise LLMError(f"OpenAI returned HTTP {resp.status_code}: {resp.text[:200]}")
        try:
            return resp.json()["choices"][0]["message"]["content"] or ""
        except (KeyError, IndexError, TypeError) as exc:
            raise LLMError("unexpected OpenAI response shape") from exc


class AnthropicChat:
    """Anthropic Messages API."""

    URL = "https://api.anthropic.com/v1/messages"
    VERSION = "2023-06-01"

    def __init__(
        self,
        api_key: str,
        model: str = "claude-sonnet-5-5",
        client: httpx.Client | None = None,
        timeout: float = 60.0,
        max_tokens: int = 800,
    ) -> None:
        self.name = f"anthropic:{model}"
        self.model = model
        self.max_tokens = max_tokens
        self._headers = {"x-api-key": api_key, "anthropic-version": self.VERSION}
        self._client = client or httpx.Client(timeout=timeout)

    def complete(self, system: str, user: str) -> str:
        resp = self._client.post(
            self.URL,
            headers=self._headers,
            json={
                "model": self.model,
                "max_tokens": self.max_tokens,
                "temperature": 0,
                "system": system,
                "messages": [{"role": "user", "content": user}],
            },
        )
        if resp.status_code != 200:
            raise LLMError(f"Anthropic returned HTTP {resp.status_code}: {resp.text[:200]}")
        try:
            blocks = resp.json()["content"]
            return "".join(b.get("text", "") for b in blocks if b.get("type") == "text")
        except (KeyError, TypeError, AttributeError) as exc:
            raise LLMError("unexpected Anthropic response shape") from exc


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
