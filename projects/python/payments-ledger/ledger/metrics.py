# A small thread-safe Prometheus registry: counters, gauges and one latency histogram,
# rendered in the text exposition format at GET /metrics.
#
# Author: Animesh Kumar Dubey

"""Prometheus metrics without a client library dependency."""

from __future__ import annotations

import threading
from collections import defaultdict

LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0)

HELP = {
    "ledger_http_requests_total": ("counter", "HTTP requests by method, route template and status."),
    "ledger_http_request_duration_seconds": ("histogram", "HTTP request latency by route template."),
    "ledger_idempotent_replays_total": ("counter", "Stored responses replayed for a repeated Idempotency-Key."),
    "ledger_idempotency_conflicts_total": ("counter", "Idempotency conflicts by reason."),
    "ledger_state_conflicts_total": ("counter", "Illegal payment state transitions refused with 409."),
    "ledger_transactions_total": ("counter", "Ledger transactions posted by type."),
    "ledger_reconciliation_outcomes_total": ("counter", "Reconciliation report rows by outcome."),
    "ledger_reconciliations_total": ("counter", "Reconciliation runs: new or replayed (same file hash)."),
    "ledger_outbox_published_total": ("counter", "Outbox rows relayed."),
    "ledger_outbox_publish_failures_total": ("counter", "Outbox relay passes that stopped on a failed publish."),
    "ledger_outbox_pending": ("gauge", "Outbox rows not yet relayed."),
    "ledger_journal_transactions": ("gauge", "Ledger transactions stored in the journal."),
    "ledger_redis_errors_total": (
        "counter",
        "Redis calls that failed, or were skipped just after one (Postgres answered).",
    ),
}


def _labels(labels: dict[str, str]) -> tuple[tuple[str, str], ...]:
    return tuple(sorted((k, str(v)) for k, v in labels.items()))


def _fmt(labels: tuple[tuple[str, str], ...]) -> str:
    if not labels:
        return ""
    inner = ",".join(f'{k}="{v.replace(chr(92), chr(92) * 2).replace(chr(34), chr(92) + chr(34))}"' for k, v in labels)
    return "{" + inner + "}"


def _number(value: float) -> str:
    """All digits: ``:g`` would round a counter to six of them."""
    return str(int(value)) if float(value).is_integer() else repr(float(value))


class Metrics:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._values: dict[str, dict[tuple[tuple[str, str], ...], float]] = defaultdict(dict)
        self._hist: dict[tuple[str, tuple[tuple[str, str], ...]], list[float]] = {}

    def inc(self, name: str, value: float = 1, **labels: str) -> None:
        key = _labels(labels)
        with self._lock:
            series = self._values[name]
            series[key] = series.get(key, 0) + value

    def set(self, name: str, value: float, **labels: str) -> None:
        with self._lock:
            self._values[name][_labels(labels)] = value

    def get(self, name: str, **labels: str) -> float:
        with self._lock:
            return self._values.get(name, {}).get(_labels(labels), 0)

    def total(self, name: str) -> float:
        with self._lock:
            return sum(self._values.get(name, {}).values())

    def observe(self, name: str, seconds: float, **labels: str) -> None:
        key = (name, _labels(labels))
        with self._lock:
            # bucket counts..., then sum, then count
            state = self._hist.setdefault(key, [0.0] * (len(LATENCY_BUCKETS) + 2))
            for i, bound in enumerate(LATENCY_BUCKETS):
                if seconds <= bound:
                    state[i] += 1
            state[-2] += seconds
            state[-1] += 1

    def render(self) -> str:
        lines: list[str] = []
        with self._lock:
            values = {n: dict(s) for n, s in self._values.items()}
            hist = {k: list(v) for k, v in self._hist.items()}
        for name in sorted(set(values) | {n for n, _ in hist}):
            kind, text = HELP.get(name, ("untyped", name))
            lines.append(f"# HELP {name} {text}")
            lines.append(f"# TYPE {name} {kind}")
            for labels, value in sorted(values.get(name, {}).items()):
                lines.append(f"{name}{_fmt(labels)} {_number(value)}")
            for (hname, labels), state in sorted(hist.items()):
                if hname != name:
                    continue
                for i, bound in enumerate(LATENCY_BUCKETS):
                    lines.append(f"{name}_bucket{_fmt(labels + (('le', f'{bound:g}'),))} {_number(state[i])}")
                lines.append(f"{name}_bucket{_fmt(labels + (('le', '+Inf'),))} {_number(state[-1])}")
                lines.append(f"{name}_sum{_fmt(labels)} {state[-2]:.6f}")
                lines.append(f"{name}_count{_fmt(labels)} {_number(state[-1])}")
        return "\n".join(lines) + "\n"
