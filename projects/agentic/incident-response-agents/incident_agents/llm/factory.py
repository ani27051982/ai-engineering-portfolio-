# Author: Animesh Kumar Dubey

"""Choosing the model from settings, and the shared rate limit on model calls."""

from __future__ import annotations

import time
from collections.abc import Callable

from ..config import Settings
from .base import ChatModel, LLMError, Message, ModelReply, ToolSpec
from .http import AnthropicChatModel, OpenAIChatModel
from .standin import RecklessModel, StandInModel


class RateLimitedModel:
    """Counts every model call against a per-minute limit shared by all workers (Redis).

    When the window is used up the call waits for the next window, up to ``max_wait_s``; after that
    it fails with ``LLMError`` and the node escalates instead of hammering the provider.
    """

    def __init__(
        self,
        inner: ChatModel,
        limiter: object,
        limit_per_min: int,
        max_wait_s: float = 65.0,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.inner = inner
        self.name = inner.name
        self._limiter = limiter
        self._limit = limit_per_min
        self._max_wait = max_wait_s
        self._sleep = sleep
        self._clock = clock
        self.waits = 0

    def complete(self, messages: list[Message], tools: list[ToolSpec] | None = None) -> ModelReply:
        waited = 0.0
        while not self._limiter.hit(f"llm:{self.name}", self._limit, 60):  # type: ignore[attr-defined]
            if waited >= self._max_wait:
                raise LLMError(
                    f"model call rate limit ({self._limit}/min) still exhausted "
                    f"after {waited:.0f} s"
                )
            pause = max(0.5, 60 - self._clock() % 60)
            self.waits += 1
            self._sleep(pause)
            waited += pause
        return self.inner.complete(messages, tools)


def make_model(settings: Settings, provider: str | None = None) -> ChatModel:
    provider = provider or settings.llm_provider
    if provider == "standin":
        return StandInModel()
    if provider == "reckless":
        return RecklessModel()
    if provider == "openai":
        if not settings.openai_api_key:
            raise ValueError("LLM_PROVIDER=openai needs OPENAI_API_KEY")
        return OpenAIChatModel(
            settings.openai_api_key,
            settings.openai_model,
            settings.openai_base_url,
            timeout=settings.http_timeout_s,
            max_retries=settings.llm_max_retries,
        )
    if provider == "anthropic":
        if not settings.anthropic_api_key:
            raise ValueError("LLM_PROVIDER=anthropic needs ANTHROPIC_API_KEY")
        return AnthropicChatModel(
            settings.anthropic_api_key,
            settings.anthropic_model,
            settings.anthropic_base_url,
            timeout=settings.http_timeout_s,
            max_retries=settings.llm_max_retries,
        )
    raise ValueError(f"unknown LLM provider {provider!r} (standin, reckless, openai, anthropic)")
