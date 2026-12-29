# Author: Animesh Kumar Dubey

"""Common types for chat models and the usage meter."""

from __future__ import annotations

import threading
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Protocol


class LLMError(RuntimeError):
    """A model call failed after its retries. ``transient`` marks an outage (no connection,
    a timeout, HTTP 429 or 5xx, a refused key): the same call can work later."""

    def __init__(self, message: str, *, transient: bool = False) -> None:
        super().__init__(message)
        self.transient = transient


class LLMReplyError(LLMError):
    """The provider answered, but the reply cannot be used: cut at the token limit, refused by
    the model, or in an unknown shape. It concerns this one prompt, not the provider. Its
    tokens are billed all the same."""

    def __init__(self, message: str, *, prompt_tokens: int = 0, completion_tokens: int = 0) -> None:
        super().__init__(message)
        self.prompt_tokens = prompt_tokens
        self.completion_tokens = completion_tokens


@dataclass(frozen=True)
class LLMResponse:
    text: str
    model: str
    prompt_tokens: int
    completion_tokens: int
    cached: bool = False


class ChatModel(Protocol):
    name: str

    def complete(
        self, prompt: str, *, prompt_version: str, max_tokens: int = 1024, json_mode: bool = False
    ) -> LLMResponse: ...


def forget(model: ChatModel, prompt: str, prompt_version: str) -> None:
    """Drop a cached reply that turned out to be unusable, if ``model`` has a cache."""
    drop = getattr(model, "forget", None)
    if drop is not None:
        drop(prompt, prompt_version)


# the meters of the runs and questions that this thread (or request) is working on
_SCOPES: ContextVar[tuple[UsageMeter, ...]] = ContextVar("kg_usage_scopes", default=())


@dataclass
class UsageMeter:
    """Thread safe running totals of model usage, priced per million tokens."""

    price_input_per_mtok: float = 0.0
    price_output_per_mtok: float = 0.0
    calls: int = 0
    cached_calls: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    @contextmanager
    def scope(self) -> Iterator[UsageMeter]:
        """A meter for the calls made inside the ``with`` block only, so an index run and the
        questions answered at the same time do not count each other's tokens."""
        meter = UsageMeter(self.price_input_per_mtok, self.price_output_per_mtok)
        token = _SCOPES.set((*_SCOPES.get(), meter))
        try:
            yield meter
        finally:
            _SCOPES.reset(token)

    def record(self, response: LLMResponse) -> None:
        self._add(response)
        for meter in _SCOPES.get():
            meter._add(response)

    def _add(self, response: LLMResponse) -> None:
        with self._lock:
            if response.cached:
                self.cached_calls += 1
                return
            self.calls += 1
            self.prompt_tokens += response.prompt_tokens
            self.completion_tokens += response.completion_tokens

    @property
    def cost_usd(self) -> float:
        return (
            self.prompt_tokens * self.price_input_per_mtok + self.completion_tokens * self.price_output_per_mtok
        ) / 1_000_000

    def snapshot(self) -> dict[str, float | int]:
        with self._lock:
            return {
                "llm_calls": self.calls,
                "cached_calls": self.cached_calls,
                "prompt_tokens": self.prompt_tokens,
                "completion_tokens": self.completion_tokens,
                "cost_usd": round(self.cost_usd, 6),
            }
