# Author: Animesh Kumar Dubey

"""Common types for chat models and the usage meter."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Protocol


class LLMError(RuntimeError):
    """A model call failed after its retries, or returned something unusable."""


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

    def record(self, response: LLMResponse) -> None:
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

    def delta_since(self, before: dict[str, float | int]) -> dict[str, float | int]:
        now = self.snapshot()
        return {k: (round(now[k] - before[k], 6) if isinstance(now[k], float) else now[k] - before[k]) for k in now}
