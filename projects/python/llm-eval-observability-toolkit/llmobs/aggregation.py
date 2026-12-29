# Query side: metric summaries per window and per model or route (requests, error rate, nearest-rank
# latency percentiles, tokens, cost, evaluator pass rates), the trace list and the span tree of one
# trace. All arithmetic follows docs/contract.md so both implementations return the same numbers.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

from collections import defaultdict
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from llmobs.collector import eval_dict
from llmobs.store.base import EvalPoint, EvalRow, LlmPoint, SpanRow, Store, TraceFilter
from llmobs.store.memory import trace_duration_ms
from llmobs.util import dt_to_ns, iso_ns, parse_window, percentile, round_half_up

WINDOWS = ("5m", "1h", "1d")
GROUP_BY = ("model", "route")
NONE_KEY = "(none)"
# The default window ends at the newest span, but not at one a client's wrong clock put far ahead.
MAX_AHEAD_NS = 10 * 60 * 1_000_000_000


def _cost(values: list[Decimal | None]) -> float | None:
    priced = [v for v in values if v is not None]
    if not priced:
        return None
    return round_half_up(sum(priced, Decimal(0)), 8)


def latency_block(durations: list[float]) -> dict[str, float | None]:
    ordered = sorted(durations)
    return {"p50": percentile(ordered, 50), "p95": percentile(ordered, 95), "p99": percentile(ordered, 99)}


def pass_rates(rows: list[EvalPoint]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for name in sorted({r.evaluator for r in rows}):
        mine = [r for r in rows if r.evaluator == name]
        passed = sum(1 for r in mine if r.passed)
        out[name] = {"total": len(mine), "passed": passed, "pass_rate": round_half_up(passed / len(mine), 4)}
    return out


def group_summary(key: str, points: list[LlmPoint], evals: list[EvalPoint]) -> dict[str, Any]:
    n = len(points)
    errors = sum(1 for p in points if p.status == "ERROR")
    return {
        "key": key,
        "requests": n,
        "errors": errors,
        "error_rate": round_half_up(errors / n, 4) if n else 0.0,
        "latency_ms": latency_block([p.duration_ms for p in points]),
        "input_tokens": sum(p.input_tokens or 0 for p in points),
        "output_tokens": sum(p.output_tokens or 0 for p in points),
        "cost_usd": _cost([p.cost_usd for p in points]),
        "unpriced_requests": sum(1 for p in points if p.cost_usd is None),
        "evals": pass_rates(evals),
    }


def metrics_summary(
    store: Store, window: str, group_by: str, end: datetime | None = None, now: datetime | None = None
) -> dict[str, Any]:
    """One window of live traffic. Without `end` it ends at the newest span that is not more than 10
    minutes ahead of `now` (default: the clock), or at `now` when there is none."""
    if window not in WINDOWS:
        raise ValueError(f"window must be one of {', '.join(WINDOWS)}")
    if group_by not in GROUP_BY:
        raise ValueError(f"group_by must be one of {', '.join(GROUP_BY)}")
    if end is not None:
        end_ns = dt_to_ns(end)
    else:
        now_ns = dt_to_ns(now or datetime.now(UTC))
        latest = store.latest_end_ns(now_ns + MAX_AHEAD_NS)
        end_ns = latest if latest is not None else now_ns
    start_ns = end_ns - int(parse_window(window).total_seconds()) * 1_000_000_000
    points = store.llm_points(start_ns, end_ns)
    evals = store.evals(start_ns, end_ns)
    by_points: dict[str, list[LlmPoint]] = defaultdict(list)
    by_evals: dict[str, list[EvalPoint]] = defaultdict(list)
    for p in points:
        by_points[getattr(p, group_by) or NONE_KEY].append(p)
    for e in evals:
        by_evals[getattr(e, group_by) or NONE_KEY].append(e)
    keys = sorted(set(by_points) | set(by_evals))
    return {
        "window": window,
        "group_by": group_by,
        "start": iso_ns(start_ns),
        "end": iso_ns(end_ns),
        "groups": [group_summary(k, by_points.get(k, []), by_evals.get(k, [])) for k in keys],
    }


# ---------------------------------------------------------------- traces


def _by_start(span: SpanRow) -> tuple[int, str]:
    return (span.start_ns, span.span_id)


def _roots(spans: list[SpanRow]) -> list[SpanRow]:
    """Spans without a stored parent; the earliest span when every parent is stored (a cycle)."""
    ids = {s.span_id for s in spans}
    roots = sorted((s for s in spans if s.parent_span_id is None or s.parent_span_id not in ids), key=_by_start)
    return roots or [min(spans, key=_by_start)]


def depth_first(spans: list[SpanRow]) -> list[tuple[SpanRow, int]]:
    """Every span exactly once with its depth, children by start time. Clients choose the parent ids,
    so there is no recursion (a chain can be thousands deep), and the spans of a cycle, which no root
    leads to, follow as extra roots."""
    children: dict[str, list[SpanRow]] = defaultdict(list)
    for s in sorted(spans, key=_by_start, reverse=True):  # reversed: the stack below turns it round again
        if s.parent_span_id:
            children[s.parent_span_id].append(s)
    out: list[tuple[SpanRow, int]] = []
    seen: set[str] = set()
    for root in [*_roots(spans), *sorted(spans, key=_by_start)]:
        stack = [(root, 0)]
        while stack:
            span, depth = stack.pop()
            if span.span_id in seen:
                continue
            seen.add(span.span_id)
            out.append((span, depth))
            stack.extend((child, depth + 1) for child in children.get(span.span_id, ()))
    return out


def trace_summary(spans: list[SpanRow]) -> dict[str, Any]:
    roots = _roots(spans)
    true_root = next((s for s in roots if s.parent_span_id is None), None)
    head = true_root or roots[0]
    start = min(s.start_ns for s in spans)
    return {
        "trace_id": head.trace_id,
        "root_span_id": true_root.span_id if true_root else None,
        "name": head.name,
        "kind": head.kind,
        "app": head.app,
        "route": head.route,
        "status": "ERROR" if any(s.status == "ERROR" for s in spans) else "OK",
        "start_time": iso_ns(start),
        "duration_ms": round_half_up(trace_duration_ms(spans), 3),
        "span_count": len(spans),
        "cost_usd": _cost([s.cost_usd for s in spans if s.kind == "llm"]),
        "models": sorted({s.model for s in spans if s.model}),
    }


def list_traces(store: Store, f: TraceFilter) -> dict[str, Any]:
    return {"traces": [trace_summary(spans) for spans in store.find_traces(f)]}


def trace_detail(store: Store, trace_id: str) -> dict[str, Any] | None:
    spans = store.get_trace(trace_id)
    if not spans:
        return None
    evals: dict[str, list[EvalRow]] = defaultdict(list)
    for e in store.evals_for_trace(trace_id):
        evals[e.span_id].append(e)
    start = min(s.start_ns for s in spans)
    ordered: list[dict[str, Any]] = []

    for span, depth in depth_first(spans):
        ordered.append(
            {
                "span_id": span.span_id,
                "parent_span_id": span.parent_span_id,
                "name": span.name,
                "kind": span.kind,
                "depth": depth,
                "offset_ms": round_half_up((span.start_ns - start) / 1_000_000, 3),
                "start_time": iso_ns(span.start_ns),
                "end_time": iso_ns(span.end_ns),
                "duration_ms": span.duration_ms,
                "status": span.status,
                "status_message": span.status_message,
                "app": span.app,
                "route": span.route,
                "model": span.model,
                "input_tokens": span.input_tokens,
                "output_tokens": span.output_tokens,
                "cost_usd": float(span.cost_usd) if span.cost_usd is not None else None,
                "attributes": span.attributes,
                "evals": [eval_dict(e) for e in sorted(evals.get(span.span_id, []), key=lambda e: e.evaluator)],
            }
        )
    summary = trace_summary(spans)
    return {
        "trace_id": trace_id,
        "start_time": summary["start_time"],
        "duration_ms": summary["duration_ms"],
        "status": summary["status"],
        "cost_usd": summary["cost_usd"],
        "spans": ordered,
    }
