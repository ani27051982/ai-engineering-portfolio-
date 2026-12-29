# Author: Animesh Kumar Dubey

"""A small Prometheus text-format registry (counters, gauges, histograms with labels)."""

from __future__ import annotations

import threading
from collections import defaultdict
from collections.abc import Callable

LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)

Labels = tuple[tuple[str, str], ...]


def _labels(labels: dict[str, str] | None) -> Labels:
    return tuple(sorted((labels or {}).items()))


def _fmt(labels: Labels, extra: tuple[tuple[str, str], ...] = ()) -> str:
    items = labels + extra
    if not items:
        return ""
    escaped = ",".join(
        f'{k}="{str(v).replace(chr(92), chr(92) * 2).replace(chr(34), chr(92) + chr(34))}"' for k, v in items
    )
    return "{" + escaped + "}"


class Registry:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._help: dict[str, tuple[str, str]] = {}
        self._values: dict[str, dict[Labels, float]] = defaultdict(dict)
        self._hist: dict[str, dict[Labels, list[float]]] = defaultdict(dict)
        self._buckets: dict[str, tuple[float, ...]] = {}
        self._gauge_fns: dict[str, Callable[[], dict[Labels, float]]] = {}

    def counter(self, name: str, help_text: str) -> None:
        self._help[name] = ("counter", help_text)

    def gauge(self, name: str, help_text: str, fn: Callable[[], dict[str, float]] | None = None) -> None:
        self._help[name] = ("gauge", help_text)
        if fn is not None:
            self._gauge_fns[name] = lambda: {(("kind", k),) if k else (): v for k, v in fn().items()}

    def histogram(self, name: str, help_text: str, buckets: tuple[float, ...] = LATENCY_BUCKETS) -> None:
        self._help[name] = ("histogram", help_text)
        self._buckets[name] = buckets

    def inc(self, name: str, value: float = 1.0, labels: dict[str, str] | None = None) -> None:
        key = _labels(labels)
        with self._lock:
            self._values[name][key] = self._values[name].get(key, 0.0) + value

    def set(self, name: str, value: float, labels: dict[str, str] | None = None) -> None:
        with self._lock:
            self._values[name][_labels(labels)] = value

    def observe(self, name: str, value: float, labels: dict[str, str] | None = None) -> None:
        buckets = self._buckets[name]
        key = _labels(labels)
        with self._lock:
            row = self._hist[name].setdefault(key, [0.0] * (len(buckets) + 2))
            for i, bound in enumerate(buckets):
                if value <= bound:
                    row[i] += 1
            row[-2] += 1  # count
            row[-1] += value  # sum

    def value(self, name: str, labels: dict[str, str] | None = None) -> float:
        with self._lock:
            return self._values[name].get(_labels(labels), 0.0)

    def render(self) -> str:
        lines: list[str] = []
        # Outside the lock: a gauge may ask the database, and every request counts under the lock.
        gauges: dict[str, dict] = {}
        for name, read in list(self._gauge_fns.items()):
            try:
                gauges[name] = read()
            except Exception:  # a broken gauge must not break /metrics
                pass
        with self._lock:
            for name in sorted(self._help):
                kind, help_text = self._help[name]
                lines.append(f"# HELP {name} {help_text}")
                lines.append(f"# TYPE {name} {kind}")
                if kind == "histogram":
                    buckets = self._buckets[name]
                    for labels, row in sorted(self._hist[name].items()):
                        for i, bound in enumerate(buckets):
                            lines.append(f"{name}_bucket{_fmt(labels, (('le', repr(bound)),))} {_number(row[i])}")
                        lines.append(f"{name}_bucket{_fmt(labels, (('le', '+Inf'),))} {_number(row[-2])}")
                        lines.append(f"{name}_count{_fmt(labels)} {_number(row[-2])}")
                        lines.append(f"{name}_sum{_fmt(labels)} {row[-1]:.6f}")
                    continue
                values = dict(self._values[name])
                values.update(gauges.get(name, {}))
                for labels, value in sorted(values.items()):
                    lines.append(f"{name}{_fmt(labels)} {_number(value)}")
        return "\n".join(lines) + "\n"


def _number(value: float) -> str:
    """Every digit: ``:g`` would turn 1234567 into 1.23457e+06."""
    return str(int(value)) if float(value).is_integer() else repr(float(value))


def default_registry() -> Registry:
    reg = Registry()
    reg.counter("sql_questions_total", "Questions asked, by outcome status.")
    reg.histogram("sql_ask_duration_seconds", "End to end /ask latency in seconds, by status.")
    reg.histogram("sql_execution_duration_seconds", "Warehouse execution time in seconds, by backend.")
    reg.counter("sql_guard_blocks_total", "Generated queries blocked by the SQL guard, by rule.")
    reg.counter("sql_repairs_total", "Self-correction attempts, by trigger (guard, cost, error, empty).")
    reg.counter("sql_result_cache_total", "Result cache lookups, by result (hit or miss).")
    reg.counter("sql_rate_limited_total", "Requests rejected by the rate limit.")
    reg.counter("sql_feedback_total", "Feedback received, by rating.")
    reg.counter("sql_events_failed_total", "Events that could not be published or recorded, by topic.")
    reg.counter("sql_llm_tokens_total", "Model tokens used, by kind (prompt or completion).")
    return reg
