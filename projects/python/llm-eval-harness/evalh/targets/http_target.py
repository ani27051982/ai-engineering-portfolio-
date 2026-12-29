# Author: Animesh Kumar Dubey

"""HTTP target: POST each case to any agent endpoint and read back output, tool calls and usage.

Request body:  {"case_id", "message", "context", "seed"}
Response body: {"output": str,
                "tool_calls": [{"name": str, "args": {...}}],        (optional)
                "usage": {"input_tokens": int, "output_tokens": int}, (optional)
                "messages": [...]}                                     (optional)
Latency is measured by the harness around the HTTP call. A response that breaks this shape is an error of the
trial: a check on tool calls or tokens must not pass because they could not be read.
"""

from __future__ import annotations

import time
from typing import Any

import httpx

from ..suite import CaseInput
from ..trace import ToolCall, Trace, estimate_tokens

MAX_TOKENS = 1_000_000_000  # above any real count; the results store keeps 32-bit totals


def _tool_calls(raw: Any) -> list[ToolCall]:
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ValueError("'tool_calls' is not a list")
    calls = []
    for i, c in enumerate(raw):
        if not isinstance(c, dict) or not isinstance(c.get("name"), str) or not c["name"]:
            raise ValueError(f"tool_calls[{i}] is not an object with a string 'name'")
        args = c.get("args") or {}
        if not isinstance(args, dict):
            raise ValueError(f"tool_calls[{i}].args is not an object")
        calls.append(ToolCall(c["name"], args, c.get("result")))
    return calls


def _token_count(usage: dict[str, Any], key: str) -> int | None:
    n = usage.get(key)
    if n is None:
        return None
    if isinstance(n, bool) or not isinstance(n, (int, float)) or n != n or not 0 <= n <= MAX_TOKENS:
        raise ValueError(f"usage.{key} is not a token count: {n!r}")
    return int(n)


class HttpTarget:
    def __init__(self, url: str, timeout: float = 30.0, transport: httpx.BaseTransport | None = None,
                 headers: dict[str, str] | None = None):
        self.url = url
        self.name = url
        self._client = httpx.Client(timeout=timeout, transport=transport, headers=headers or {})

    def run(self, case_input: CaseInput, seed: int, case_id: str = "") -> Trace:
        body = {"case_id": case_id, "message": case_input.message, "context": case_input.context, "seed": seed}
        trace = Trace(messages=[{"role": "user", "content": case_input.message}])
        started = time.perf_counter()
        try:
            resp = self._client.post(self.url, json=body)
            trace.latency_ms = round((time.perf_counter() - started) * 1000, 3)
            if resp.status_code >= 400:
                trace.error = f"HTTP {resp.status_code} from {self.url}"
                return trace
            data = resp.json()
            if not isinstance(data, dict) or not isinstance(data.get("output"), str):
                trace.error = "response JSON has no string field 'output'"
                return trace
        except (httpx.HTTPError, ValueError) as exc:
            trace.latency_ms = round((time.perf_counter() - started) * 1000, 3)
            trace.error = f"{type(exc).__name__}: {exc}"
            return trace
        usage = data.get("usage")
        usage = usage if isinstance(usage, dict) else {}
        try:
            trace.tool_calls = _tool_calls(data.get("tool_calls"))
            tokens = _token_count(usage, "input_tokens"), _token_count(usage, "output_tokens")
        except ValueError as exc:
            trace.error = f"malformed response: {exc}"
            return trace
        trace.output = data["output"]
        messages = data.get("messages")
        if isinstance(messages, list) and all(isinstance(m, dict) for m in messages):
            trace.messages = messages
        else:
            trace.messages.append({"role": "assistant", "content": trace.output})
        if tokens[0] is not None and tokens[1] is not None:
            trace.input_tokens, trace.output_tokens = tokens
        else:  # no usage, or only half of it: a token budget needs a number to compare
            trace.input_tokens = estimate_tokens(case_input.message)
            trace.output_tokens = estimate_tokens(trace.output)
            trace.tokens_estimated = True
        return trace
