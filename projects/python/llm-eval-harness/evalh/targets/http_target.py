# Author: Animesh Kumar Dubey

"""HTTP target: POST each case to any agent endpoint and read back output, tool calls and usage.

Request body:  {"case_id", "message", "context", "seed"}
Response body: {"output": str,
                "tool_calls": [{"name": str, "args": {...}}],        (optional)
                "usage": {"input_tokens": int, "output_tokens": int}, (optional)
                "messages": [...]}                                     (optional)
Latency is measured by the harness around the HTTP call.
"""

from __future__ import annotations

import time

import httpx

from ..suite import CaseInput
from ..trace import ToolCall, Trace, estimate_tokens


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
        trace.output = data["output"]
        trace.tool_calls = [ToolCall(c.get("name", ""), c.get("args") or {}, c.get("result"))
                            for c in data.get("tool_calls") or []]
        if isinstance(data.get("messages"), list):
            trace.messages = data["messages"]
        else:
            trace.messages.append({"role": "assistant", "content": trace.output})
        usage = data.get("usage")
        if isinstance(usage, dict):
            trace.input_tokens = int(usage.get("input_tokens", 0))
            trace.output_tokens = int(usage.get("output_tokens", 0))
        else:
            trace.input_tokens = estimate_tokens(case_input.message)
            trace.output_tokens = estimate_tokens(trace.output)
            trace.tokens_estimated = True
        return trace
