# Author: Animesh Kumar Dubey

"""OpenAI Chat Completions and Embeddings over plain HTTP."""

from __future__ import annotations

from typing import Any

import httpx

from .base import LLMError, LLMReplyError, LLMResponse
from .http import post_json


class OpenAIChat:
    def __init__(
        self,
        api_key: str,
        model: str = "gpt-4o-mini",
        base_url: str = "https://api.openai.com/v1",
        timeout_s: float = 60.0,
        max_retries: int = 3,
        client: httpx.Client | None = None,
        sleep: Any = None,
    ) -> None:
        self.model = model
        self.name = f"openai:{model}"
        self._url = f"{base_url.rstrip('/')}/chat/completions"
        self._headers = {"Authorization": f"Bearer {api_key}"}
        self._client = client or httpx.Client(timeout=timeout_s)
        self._max_retries = max_retries
        self._sleep = sleep

    def complete(
        self, prompt: str, *, prompt_version: str, max_tokens: int = 1024, json_mode: bool = False
    ) -> LLMResponse:
        payload: dict[str, Any] = {
            "model": self.model,
            "messages": [{"role": "user", "content": prompt}],
            "temperature": 0,
            "max_tokens": max_tokens,
        }
        if json_mode:
            payload["response_format"] = {"type": "json_object"}
        kwargs = {"sleep": self._sleep} if self._sleep else {}
        body = post_json(
            self._client, self._url, headers=self._headers, payload=payload, max_retries=self._max_retries, **kwargs
        )
        try:
            choice = body["choices"][0]
            text = choice["message"]["content"] or ""
            finish = choice.get("finish_reason") or "stop"
            usage = body.get("usage") or {}
        except (AttributeError, KeyError, IndexError, TypeError) as exc:
            raise LLMReplyError("unexpected OpenAI response shape") from exc
        if finish != "stop":  # "length" (cut at max_tokens) or "content_filter"
            raise LLMReplyError(
                f"the OpenAI reply is incomplete (finish_reason {finish})",
                prompt_tokens=int(usage.get("prompt_tokens", 0)),
                completion_tokens=int(usage.get("completion_tokens", 0)),
            )
        return LLMResponse(
            text=text,
            model=self.model,
            prompt_tokens=int(usage.get("prompt_tokens", 0)),
            completion_tokens=int(usage.get("completion_tokens", 0)),
        )


class OpenAIEmbedder:
    """text-embedding-3 models accept ``dimensions``, so the vectors match EMBEDDING_DIM
    (and the pgvector column) without a schema change."""

    def __init__(
        self,
        api_key: str,
        model: str = "text-embedding-3-small",
        dim: int = 384,
        base_url: str = "https://api.openai.com/v1",
        timeout_s: float = 60.0,
        max_retries: int = 3,
        client: httpx.Client | None = None,
        batch_size: int = 64,
        sleep: Any = None,
    ) -> None:
        self.model = model
        self.dim = dim
        self.name = f"openai:{model}:{dim}"
        self._url = f"{base_url.rstrip('/')}/embeddings"
        self._headers = {"Authorization": f"Bearer {api_key}"}
        self._client = client or httpx.Client(timeout=timeout_s)
        self._max_retries = max_retries
        self._batch = batch_size
        self._sleep = sleep
        self.prompt_tokens = 0

    def embed(self, texts: list[str]) -> list[list[float]]:
        vectors: list[list[float]] = []
        kwargs = {"sleep": self._sleep} if self._sleep else {}
        for start in range(0, len(texts), self._batch):
            batch = texts[start : start + self._batch]
            body = post_json(
                self._client,
                self._url,
                headers=self._headers,
                payload={"model": self.model, "input": batch, "dimensions": self.dim},
                max_retries=self._max_retries,
                **kwargs,
            )
            try:
                rows = sorted(body["data"], key=lambda row: row["index"])
                got = [list(map(float, row["embedding"])) for row in rows]
            except (KeyError, TypeError, ValueError) as exc:
                raise LLMError("unexpected OpenAI embeddings response shape") from exc
            if len(got) != len(batch) or any(len(v) != self.dim for v in got):
                raise LLMError("OpenAI returned the wrong number or size of embeddings")
            self.prompt_tokens += int((body.get("usage") or {}).get("prompt_tokens", 0))
            vectors.extend(got)
        return vectors
