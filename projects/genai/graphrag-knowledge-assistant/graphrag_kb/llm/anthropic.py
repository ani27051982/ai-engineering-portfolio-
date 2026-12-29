# Author: Animesh Kumar Dubey

"""Anthropic Messages API over plain HTTP.

Two things differ from the OpenAI adapter. No ``temperature`` is sent: the current models
refuse a non-default value with HTTP 400. And they think before they answer, which counts
against ``max_tokens``, so every call gets at least ``MIN_MAX_TOKENS`` and ``output_config.effort``
controls the depth. A reply is used only when the model finished it (``stop_reason``)."""

from __future__ import annotations

from typing import Any

import httpx

from .base import LLMReplyError, LLMResponse
from .http import post_json

API_VERSION = "2023-06-01"
MIN_MAX_TOKENS = 16_000
FINISHED = {"end_turn", "stop_sequence"}


class AnthropicChat:
    def __init__(
        self,
        api_key: str,
        model: str = "claude-sonnet-5-5",
        base_url: str = "https://api.anthropic.com",
        timeout_s: float = 60.0,
        max_retries: int = 3,
        client: httpx.Client | None = None,
        sleep: Any = None,
        effort: str | None = "medium",
    ) -> None:
        self.model = model
        self.name = f"anthropic:{model}"
        self._url = f"{base_url.rstrip('/')}/v1/messages"
        self._headers = {"x-api-key": api_key, "anthropic-version": API_VERSION}
        self._client = client or httpx.Client(timeout=timeout_s)
        self._max_retries = max_retries
        self._sleep = sleep
        self._effort = effort

    def complete(
        self, prompt: str, *, prompt_version: str, max_tokens: int = 1024, json_mode: bool = False
    ) -> LLMResponse:
        content = prompt
        if json_mode:
            content += "\n\nRespond with the JSON object only, no prose and no code fences."
        payload: dict[str, Any] = {
            "model": self.model,
            "max_tokens": max(max_tokens, MIN_MAX_TOKENS),
            "messages": [{"role": "user", "content": content}],
        }
        if self._effort:
            payload["output_config"] = {"effort": self._effort}
        kwargs = {"sleep": self._sleep} if self._sleep else {}
        body = post_json(
            self._client, self._url, headers=self._headers, payload=payload, max_retries=self._max_retries, **kwargs
        )
        try:
            text = "".join(block.get("text", "") for block in body["content"] if block.get("type") == "text")
            usage = body.get("usage") or {}
            stop = body.get("stop_reason") or "missing"
        except (AttributeError, KeyError, TypeError) as exc:
            raise LLMReplyError("unexpected Anthropic response shape") from exc
        if stop not in FINISHED:  # "max_tokens" (cut), "refusal" and others
            raise LLMReplyError(
                f"the Anthropic reply is not complete (stop_reason {stop})",
                prompt_tokens=int(usage.get("input_tokens", 0)),
                completion_tokens=int(usage.get("output_tokens", 0)),
            )
        return LLMResponse(
            text=text,
            model=self.model,
            prompt_tokens=int(usage.get("input_tokens", 0)),
            completion_tokens=int(usage.get("output_tokens", 0)),
        )
