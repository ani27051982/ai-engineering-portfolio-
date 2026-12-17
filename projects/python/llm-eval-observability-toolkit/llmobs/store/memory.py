# In-memory store: the default when DATABASE_URL is not set (tests, demo, a laptop). Same
# semantics as the Postgres store, including idempotent writes and the outbox, with sorted
# indexes on span end time so the alert engine's thousands of window queries stay fast.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import bisect
import copy
import threading
from collections import defaultdict
from collections.abc import Callable, Iterable
from typing import Any

from llmobs.store.base import AlertRow, EvalRow, LlmPoint, OutboxEvent, SpanRow, TraceFilter


def trace_duration_ms(spans: list[SpanRow]) -> float:
    roots = [s for s in spans if s.parent_span_id is None]
    if roots:
        return max(r.duration_ms for r in roots)
    return (max(s.end_ns for s in spans) - min(s.start_ns for s in spans)) / 1_000_000


def summary_sort_key(spans: list[SpanRow]) -> tuple[int, str]:
    return (min(s.start_ns for s in spans), spans[0].trace_id)


class MemoryStore:
    kind = "memory"

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._spans: dict[str, SpanRow] = {}
        self._traces: dict[str, list[str]] = defaultdict(list)
        self._llm_index: list[tuple[int, str]] = []  # (end_ns, span_id), sorted
        self._evals: dict[tuple[str, str], EvalRow] = {}
        self._eval_index: list[tuple[int, str, str]] = []  # (span_end_ns, span_id, evaluator), sorted
        self._alerts: dict[str, AlertRow] = {}
        self._alert_events: set[tuple[str, str]] = set()
        self._outbox: list[OutboxEvent] = []
        self._outbox_seq = 0
        self._runs: dict[str, dict[str, Any]] = {}

    def ping(self) -> bool:
        return True

    # ------------------------------------------------------------ spans

    def insert_spans(self, rows: list[SpanRow], events_for: Callable[[SpanRow], list[OutboxEvent]]) -> set[str]:
        new: set[str] = set()
        with self._lock:
            for row in rows:
                if row.span_id in self._spans or row.span_id in new:
                    continue
                self._spans[row.span_id] = row
                self._traces[row.trace_id].append(row.span_id)
                if row.kind == "llm":
                    bisect.insort(self._llm_index, (row.end_ns, row.span_id))
                for event in events_for(row):
                    self._append_outbox(event)
                new.add(row.span_id)
        return new

    def get_trace(self, trace_id: str) -> list[SpanRow]:
        with self._lock:
            return [self._spans[s] for s in self._traces.get(trace_id, [])]

    def find_traces(self, f: TraceFilter) -> list[list[SpanRow]]:
        with self._lock:
            traces = [[self._spans[s] for s in ids] for ids in self._traces.values()]
        out = []
        for spans in traces:
            if f.route and not any(s.route == f.route for s in spans):
                continue
            if f.app and not any(s.app == f.app for s in spans):
                continue
            if f.model and not any(s.model == f.model for s in spans):
                continue
            status = "ERROR" if any(s.status == "ERROR" for s in spans) else "OK"
            if f.status and f.status != status:
                continue
            if f.min_latency_ms is not None and trace_duration_ms(spans) < f.min_latency_ms:
                continue
            out.append(spans)
        out.sort(key=summary_sort_key, reverse=True)
        return out[: f.limit]

    def llm_points(
        self, start_ns: int, end_ns: int, app: str | None = None, route: str | None = None, model: str | None = None
    ) -> list[LlmPoint]:
        with self._lock:
            lo = bisect.bisect_right(self._llm_index, (start_ns, "\uffff"))
            hi = bisect.bisect_right(self._llm_index, (end_ns, "\uffff"))
            rows = [self._spans[sid] for _, sid in self._llm_index[lo:hi]]
        return [
            LlmPoint(r.end_ns, r.duration_ms, r.status, r.app, r.route, r.model, r.input_tokens, r.output_tokens, r.cost_usd)
            for r in rows
            if (app is None or r.app == app) and (route is None or r.route == route) and (model is None or r.model == model)
        ]

    def latest_end_ns(self) -> int | None:
        with self._lock:
            if not self._spans:
                return None
            return max(s.end_ns for s in self._spans.values())

    # ------------------------------------------------------------ evaluator results

    def insert_evals(self, rows: Iterable[EvalRow]) -> int:
        count = 0
        with self._lock:
            for row in rows:
                key = (row.span_id, row.evaluator)
                if key in self._evals:
                    continue
                self._evals[key] = row
                bisect.insort(self._eval_index, (row.span_end_ns, row.span_id, row.evaluator))
                count += 1
        return count

    def evals(
        self,
        start_ns: int,
        end_ns: int,
        evaluator: str | None = None,
        app: str | None = None,
        route: str | None = None,
        model: str | None = None,
    ) -> list[EvalRow]:
        with self._lock:
            lo = bisect.bisect_right(self._eval_index, (start_ns, "\uffff", "\uffff"))
            hi = bisect.bisect_right(self._eval_index, (end_ns, "\uffff", "\uffff"))
            rows = [self._evals[(sid, ev)] for _, sid, ev in self._eval_index[lo:hi]]
        return [
            r
            for r in rows
            if (evaluator is None or r.evaluator == evaluator)
            and (app is None or r.app == app)
            and (route is None or r.route == route)
            and (model is None or r.model == model)
        ]

    def evals_for_trace(self, trace_id: str) -> list[EvalRow]:
        with self._lock:
            ids = set(self._traces.get(trace_id, []))
            return [r for (sid, _), r in self._evals.items() if sid in ids]

    # ------------------------------------------------------------ alerts

    def open_alert(self, rule: str) -> AlertRow | None:
        with self._lock:
            for row in self._alerts.values():
                if row.rule == rule and row.state in ("pending", "firing"):
                    return copy.deepcopy(row)
        return None

    def save_alert(self, row: AlertRow, events: list[OutboxEvent]) -> None:
        with self._lock:
            self._alerts[row.alert_id] = copy.deepcopy(row)
            for event in events:
                marker = (row.alert_id, event.payload.get("state", ""))
                if marker in self._alert_events:
                    continue
                self._alert_events.add(marker)
                self._append_outbox(event)

    def delete_alert(self, alert_id: str) -> None:
        with self._lock:
            self._alerts.pop(alert_id, None)

    def list_alerts(self, state: str | None = None, rule: str | None = None) -> list[AlertRow]:
        with self._lock:
            rows = [
                copy.deepcopy(r)
                for r in self._alerts.values()
                if (state is None or r.state == state) and (rule is None or r.rule == rule)
            ]
        rows.sort(key=lambda r: r.rule)
        rows.sort(key=lambda r: r.started_at, reverse=True)
        return rows

    # ------------------------------------------------------------ outbox

    def _append_outbox(self, event: OutboxEvent) -> None:
        self._outbox_seq += 1
        self._outbox.append(OutboxEvent(event.topic, event.key, event.payload, dict(event.headers), self._outbox_seq))

    def outbox_batch(self, limit: int = 200) -> list[OutboxEvent]:
        with self._lock:
            return list(self._outbox[:limit])

    def outbox_mark_published(self, ids: list[int]) -> None:
        done = set(ids)
        with self._lock:
            self._outbox = [e for e in self._outbox if e.id not in done]

    def outbox_pending(self) -> int:
        with self._lock:
            return len(self._outbox)

    # ------------------------------------------------------------ offline runs

    def save_run(self, report: dict[str, Any]) -> None:
        with self._lock:
            self._runs[report["run_id"]] = copy.deepcopy(report)

    def list_runs(self) -> list[dict[str, Any]]:
        with self._lock:
            runs = sorted(self._runs.values(), key=lambda r: (r.get("created_at") or "", r["run_id"]), reverse=True)
            return [run_summary(r) for r in runs]

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        with self._lock:
            run = self._runs.get(run_id)
            return copy.deepcopy(run) if run else None

    def close(self) -> None:
        pass


def run_summary(report: dict[str, Any]) -> dict[str, Any]:
    return {k: report.get(k) for k in ("run_id", "dataset", "variant", "model", "created_at", "summary")}
