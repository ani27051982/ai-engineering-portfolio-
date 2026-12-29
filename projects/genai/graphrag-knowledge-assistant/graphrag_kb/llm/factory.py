# Author: Animesh Kumar Dubey

"""Build the configured chat model and embedder, wrapped with the response cache and
the usage meter."""

from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

from ..config import Settings
from ..embeddings import Embedder, HashingEmbedder
from ..text import sha256_text
from .anthropic import AnthropicChat
from .base import ChatModel, LLMReplyError, LLMResponse, UsageMeter
from .openai import OpenAIChat, OpenAIEmbedder

_FRESH: ContextVar[bool] = ContextVar("kg_fresh_replies", default=False)


@contextmanager
def fresh_replies(enabled: bool = True) -> Iterator[None]:
    """Inside the ``with`` block replies are not read from the cache (they are still stored):
    a full re-index asks the model again."""
    token = _FRESH.set(enabled)
    try:
        yield
    finally:
        _FRESH.reset(token)


class MeteredChatModel:
    """Adds the LLM response cache (keyed by model, prompt version and prompt hash) and
    usage accounting to any ChatModel. Callers that validate a reply ``forget`` it when it is
    not usable, so a bad reply is not served again until its TTL ends."""

    def __init__(
        self, inner: ChatModel, meter: UsageMeter, cache: Any | None = None, cache_ttl_s: int = 7 * 24 * 3600
    ) -> None:
        self.inner = inner
        self.name = inner.name
        self.meter = meter
        self.cache = cache
        self.cache_ttl_s = cache_ttl_s

    def cache_key(self, prompt: str, prompt_version: str) -> str:
        return f"llm:{self.name}:{prompt_version}:{sha256_text(prompt)}"

    def forget(self, prompt: str, prompt_version: str) -> None:
        if self.cache is not None:
            self.cache.delete(self.cache_key(prompt, prompt_version))

    def complete(
        self, prompt: str, *, prompt_version: str, max_tokens: int = 1024, json_mode: bool = False
    ) -> LLMResponse:
        key = self.cache_key(prompt, prompt_version)
        if self.cache is not None and not _FRESH.get():
            hit = self.cache.get(key)
            if hit is not None:
                data = json.loads(hit)
                response = LLMResponse(
                    text=data["text"],
                    model=data["model"],
                    prompt_tokens=data["prompt_tokens"],
                    completion_tokens=data["completion_tokens"],
                    cached=True,
                )
                self.meter.record(response)
                return response
        try:
            response = self.inner.complete(
                prompt, prompt_version=prompt_version, max_tokens=max_tokens, json_mode=json_mode
            )
        except LLMReplyError as exc:
            self.meter.record(LLMResponse("", self.name, exc.prompt_tokens, exc.completion_tokens))
            raise
        self.meter.record(response)
        if self.cache is not None:
            self.cache.set(
                key,
                json.dumps(
                    {
                        "text": response.text,
                        "model": response.model,
                        "prompt_tokens": response.prompt_tokens,
                        "completion_tokens": response.completion_tokens,
                    }
                ),
                self.cache_ttl_s,
            )
        return response


def build_chat_model(settings: Settings, meter: UsageMeter, cache: Any | None = None) -> MeteredChatModel | None:
    """None means the offline stand-ins are used."""
    inner: ChatModel
    if settings.llm_provider == "openai":
        if not settings.openai_api_key:
            raise ValueError("LLM_PROVIDER=openai needs OPENAI_API_KEY")
        inner = OpenAIChat(
            settings.openai_api_key,
            settings.openai_model,
            settings.openai_base_url,
            settings.http_timeout_s,
            settings.http_max_retries,
        )
    elif settings.llm_provider == "anthropic":
        if not settings.anthropic_api_key:
            raise ValueError("LLM_PROVIDER=anthropic needs ANTHROPIC_API_KEY")
        inner = AnthropicChat(
            settings.anthropic_api_key,
            settings.anthropic_model,
            settings.anthropic_base_url,
            settings.http_timeout_s,
            settings.http_max_retries,
            effort=settings.anthropic_effort,
        )
    else:
        return None
    return MeteredChatModel(inner, meter, cache, settings.llm_cache_ttl_s)


def build_embedder(settings: Settings) -> Embedder:
    if settings.embeddings_provider == "openai":
        if not settings.openai_api_key:
            raise ValueError("EMBEDDINGS_PROVIDER=openai needs OPENAI_API_KEY")
        return OpenAIEmbedder(
            settings.openai_api_key,
            settings.openai_embed_model,
            settings.embedding_dim,
            settings.openai_base_url,
            settings.http_timeout_s,
            settings.http_max_retries,
        )
    return HashingEmbedder(settings.embedding_dim)
