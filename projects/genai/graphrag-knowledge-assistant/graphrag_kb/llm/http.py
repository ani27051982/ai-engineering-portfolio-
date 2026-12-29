# Author: Animesh Kumar Dubey

"""POST with retries: 429 and 5xx responses, timeouts and connection errors are retried
with exponential backoff (honouring Retry-After), anything else fails at once."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any

import httpx

from .base import LLMError

logger = logging.getLogger(__name__)

RETRY_STATUS = {408, 409, 425, 429, 500, 502, 503, 504, 529}


def post_json(
    client: httpx.Client,
    url: str,
    *,
    headers: dict[str, str],
    payload: dict[str, Any],
    max_retries: int = 3,
    backoff_s: float = 0.5,
    max_backoff_s: float = 8.0,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    attempt = 0
    while True:
        attempt += 1
        try:
            response = client.post(url, headers=headers, json=payload)
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            if attempt > max_retries:
                raise LLMError(f"request to {url} failed after {attempt} attempts: {exc}", transient=True) from exc
            delay = min(max_backoff_s, backoff_s * 2 ** (attempt - 1))
            logger.warning("model call error %s, retry %d in %.1fs", type(exc).__name__, attempt, delay)
            sleep(delay)
            continue
        if response.status_code < 300:
            try:
                return response.json()
            except ValueError as exc:
                raise LLMError(f"{url} returned a body that is not JSON") from exc
        if response.status_code in RETRY_STATUS and attempt <= max_retries:
            delay = _retry_after(response) or min(max_backoff_s, backoff_s * 2 ** (attempt - 1))
            logger.warning("model call HTTP %d, retry %d in %.1fs", response.status_code, attempt, delay)
            sleep(delay)
            continue
        raise LLMError(
            f"{url} returned HTTP {response.status_code}: {response.text[:300]}",
            # a refused key (401) concerns every call until someone replaces it, not this one prompt
            transient=response.status_code in RETRY_STATUS or response.status_code == 401,
        )


def _retry_after(response: httpx.Response) -> float | None:
    value = response.headers.get("retry-after")
    if value is None:
        return None
    try:
        return min(30.0, max(0.0, float(value)))
    except ValueError:
        return None
