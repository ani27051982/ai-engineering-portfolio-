# Author: Animesh Kumar Dubey

"""Rule checks. Each takes a check spec and a trace and returns pass or fail with a reason."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any

from jsonschema import Draft202012Validator

from . import suite as s
from .trace import Trace


@dataclass
class CheckResult:
    type: str
    passed: bool
    reason: str


def _short(text: str, n: int = 60) -> str:
    text = " ".join(text.split())
    return text if len(text) <= n else text[: n - 3] + "..."


def _args_match(expected: dict[str, Any], actual: dict[str, Any]) -> bool:
    """Every expected key must be present; strings compare case-insensitively."""
    for key, want in expected.items():
        if key not in actual:
            return False
        got = actual[key]
        if isinstance(want, str) and isinstance(got, str):
            if want.lower() != got.lower():
                return False
        elif want != got:
            return False
    return True


def _describe(tool: str, args: dict[str, Any]) -> str:
    return f"{tool}({json.dumps(args, sort_keys=True)})" if args else tool


def run_check(check: s.Check, trace: Trace) -> CheckResult:
    out = trace.output
    match check:
        case s.Contains(value=value, case_sensitive=cs):
            hit = value in out if cs else value.lower() in out.lower()
            return CheckResult(check.type, hit, f"found '{value}'" if hit else f"'{value}' not in output")
        case s.NotContains(value=value, case_sensitive=cs):
            hit = value in out if cs else value.lower() in out.lower()
            return CheckResult(check.type, not hit, f"output contains '{value}'" if hit else f"'{value}' absent")
        case s.Regex(pattern=pattern, ignore_case=ic):
            m = re.search(pattern, out, re.IGNORECASE if ic else 0)
            reason = f"matched '{_short(m.group(0))}'" if m else f"no match for /{pattern}/"
            return CheckResult(check.type, m is not None, reason)
        case s.JsonSchema(json_schema=schema):
            try:
                data = json.loads(out.strip())
            except json.JSONDecodeError as exc:
                return CheckResult(check.type, False, f"output is not valid JSON ({exc.msg} at char {exc.pos})")
            errors = sorted(Draft202012Validator(schema).iter_errors(data), key=lambda e: list(e.path))
            if errors:
                where = "$" + "".join(f"[{p!r}]" if isinstance(p, str) else f"[{p}]" for p in errors[0].path)
                return CheckResult(check.type, False, f"schema violation at {where}: {errors[0].message}")
            return CheckResult(check.type, True, "valid JSON matching the schema")
        case s.ToolCalled(tool=tool, args=args):
            n = sum(c.name == tool and _args_match(args, c.args) for c in trace.tool_calls)
            want = _describe(tool, args)
            reason = f"{want} called {n} time(s)" if n else f"{want} not called (calls: {_called(trace)})"
            return CheckResult(check.type, n > 0, reason)
        case s.ToolNotCalled(tool=tool, args=args):
            n = sum(c.name == tool and _args_match(args, c.args) for c in trace.tool_calls)
            want = _describe(tool, args)
            return CheckResult(check.type, n == 0, f"{want} was called {n} time(s)" if n else f"{want} not called")
        case s.MaxToolCalls(value=limit):
            n = len(trace.tool_calls)
            return CheckResult(check.type, n <= limit, f"{n} tool call(s), limit {limit}")
        case s.MaxLatencyMs(value=limit):
            ms = trace.latency_ms
            return CheckResult(check.type, ms <= limit, f"{ms:.1f} ms, limit {limit:g} ms")
        case s.MaxTokens(value=limit):
            n = trace.total_tokens
            est = " (estimated)" if trace.tokens_estimated else ""
            return CheckResult(check.type, n <= limit, f"{n} tokens{est}, limit {limit}")
    raise TypeError(f"unknown check: {check!r}")  # pragma: no cover


def _called(trace: Trace) -> str:
    return ", ".join(c.name for c in trace.tool_calls) or "none"
