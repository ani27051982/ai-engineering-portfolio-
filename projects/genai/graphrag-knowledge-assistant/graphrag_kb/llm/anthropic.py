# Author: Animesh Kumar Dubey

"""Anthropic Messages API over plain HTTP."""

from __future__ import annotations

from typing import Any

import httpx

from .base import LLMError, LLMResponse
from .http import post_json

API_VERSION = "2023-06-01"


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
    ) -> None:
        self.model = model
        self.name = f"anthropic:{model}"
        self._url = f"{base_url.rstrip('/')}/v1/messages"
        self._headers = {"x-api-key": api_key, "anthropic-version": API_VERSION}
        self._client = client or httpx.Client(timeout=timeout_s)
        self._max_retries = max_retries
        self._sleep = sleep

    def complete(
        self, prompt: str, *, prompt_version: str, max_tokens: int = 1024, json_mode: bool = False
    ) -> LLMResponse:
        content = prompt
        if json_mode:
            content += "\n\nRespond with the JSON object only, no prose and no code fences."
        payload = {
            "model": self.model,
            "max_tokens": max_tokens,
            "temperature": 0,
            "messages": [{"role": "user", "content": content}],
        }
        kwargs = {"sleep": self._sleep} if self._sleep else {}
        body = post_json(
            self._client, self._url, headers=self._headers, payload=payload, max_retries=self._max_retries, **kwargs
        )
        try:
            text = "".join(block.get("text", "") for block in body["content"] if block.get("type") == "text")
            usage = body.get("usage") or {}
        except (AttributeError, KeyError, TypeError) as exc:
            raise LLMError("unexpected Anthropic response shape") from exc
        return LLMResponse(
            text=text,
            model=self.model,
            prompt_tokens=int(usage.get("input_tokens", 0)),
            completion_tokens=int(usage.get("output_tokens", 0)),
        )
