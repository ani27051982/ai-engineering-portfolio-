# Process-local counters and latency histograms rendered in the Prometheus text format for
# GET /metrics; no client library, so the offline image has no extra dependency.
#
# Author: Animesh Kumar Dubey

"""Minimal Prometheus metrics.

Counters carry a small, fixed label set (endpoint, outcome, refusal reason, mode) so the number of
series stays bounded. Histograms use fixed buckets in milliseconds.
"""

from __future__ import annotations

import threading
from collections import defaultdict

BUCKETS_MS = (1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000)


def _num(v: float) -> str:
    """Every digit: ``:g`` keeps only six, so a counter above a million would move in steps."""
    return str(int(v)) if float(v).is_integer() else repr(float(v))


def _labels(labels: tuple[tuple[str, str], ...]) -> str:
    if not labels:
        return ""
    inner = ",".join(f'{k}="{v}"' for k, v in labels)
    return "{" + inner + "}"


class Metrics:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[str, dict[tuple, float]] = defaultdict(lambda: defaultdict(float))
        self._help: dict[str, str] = {}
        self._hist: dict[str, dict[tuple, list[float]]] = defaultdict(dict)

    def inc(self, name: str, help_text: str = "", value: float = 1.0, **labels: str) -> None:
        key = tuple(sorted(labels.items()))
        with self._lock:
            self._help.setdefault(name, help_text)
            self._counters[name][key] += value

    def observe(self, name: str, value_ms: float, help_text: str = "", **labels: str) -> None:
        key = tuple(sorted(labels.items()))
        with self._lock:
            self._help.setdefault(name, help_text)
            # per series: bucket counts, then sum and count at the end
            series = self._hist[name].setdefault(key, [0.0] * (len(BUCKETS_MS) + 2))
            for i, b in enumerate(BUCKETS_MS):
                if value_ms <= b:
                    series[i] += 1
            series[-2] += value_ms
            series[-1] += 1

    def value(self, name: str, **labels: str) -> float:
        with self._lock:
            return self._counters.get(name, {}).get(tuple(sorted(labels.items())), 0.0)

    def render(self) -> str:
        lines: list[str] = []
        with self._lock:
            for name in sorted(self._counters):
                lines.append(f"# HELP {name} {self._help.get(name, '')}".rstrip())
                lines.append(f"# TYPE {name} counter")
                for key, v in sorted(self._counters[name].items()):
                    lines.append(f"{name}{_labels(key)} {_num(v)}")
            for name in sorted(self._hist):
                lines.append(f"# HELP {name} {self._help.get(name, '')}".rstrip())
                lines.append(f"# TYPE {name} histogram")
                for key, s in sorted(self._hist[name].items()):
                    for i, b in enumerate(BUCKETS_MS):
                        lines.append(f"{name}_bucket{_labels(key + (('le', str(b)),))} {_num(s[i])}")
                    lines.append(f"{name}_bucket{_labels(key + (('le', '+Inf'),))} {_num(s[-1])}")
                    lines.append(f"{name}_sum{_labels(key)} {_num(round(s[-2], 3))}")
                    lines.append(f"{name}_count{_labels(key)} {_num(s[-1])}")
        return "\n".join(lines) + "\n"
