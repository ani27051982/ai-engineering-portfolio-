# Author: Animesh Kumar Dubey

"""Minimal Prometheus text exposition without extra dependencies."""

from __future__ import annotations

import threading
from collections import defaultdict

_HELP = {
    "gateway_requests_total": ("counter", "Predictions returned to callers, by version and route."),
    "gateway_mirror_predictions_total": (
        "counter",
        "Background (shadow or mirror) predictions, by version.",
    ),
    "gateway_mirror_dropped_total": (
        "counter",
        "Shadow and mirror copies dropped because the background threads were too far behind.",
    ),
    "gateway_prediction_errors_total": ("counter", "Prediction errors, by version and role."),
    "gateway_promotions_total": ("counter", "Successful promotions."),
    "gateway_promotions_blocked_total": ("counter", "Promotions blocked by gates."),
    "gateway_rollbacks_total": ("counter", "Rollbacks to an earlier production version."),
    "gateway_router_mode": ("gauge", "1 for the active router mode."),
    "gateway_canary_percent": ("gauge", "Configured canary traffic percentage."),
    "gateway_router_invalidations_total": (
        "counter",
        "Router changes made by another replica, received over Redis pub/sub.",
    ),
    "gateway_release_lock_busy_total": (
        "counter",
        "Admin calls refused because another replica held the release lock.",
    ),
    "gateway_kafka_events": (
        "gauge",
        "Kafka producer counters since start, by outcome (enqueued, delivered, dropped...).",
    ),
    "gateway_pg_log_writer": (
        "gauge",
        "Direct Postgres prediction log writer counters since start, by outcome.",
    ),
    "gateway_router_store": ("gauge", "Redis router store counters since start."),
}


def _fmt_labels(labels: tuple[tuple[str, str], ...]) -> str:
    if not labels:
        return ""
    inner = ",".join(f'{k}="{v}"' for k, v in labels)
    return "{" + inner + "}"


class Metrics:
    def __init__(self) -> None:
        self._values: dict[str, dict[tuple, float]] = defaultdict(dict)
        self._lock = threading.Lock()

    def inc(self, name: str, amount: float = 1.0, **labels: str) -> None:
        key = tuple(sorted(labels.items()))
        with self._lock:
            self._values[name][key] = self._values[name].get(key, 0.0) + amount

    def set(self, name: str, value: float, **labels: str) -> None:
        key = tuple(sorted(labels.items()))
        with self._lock:
            self._values[name][key] = value

    def get(self, name: str, **labels: str) -> float:
        return self._values.get(name, {}).get(tuple(sorted(labels.items())), 0.0)

    def render(self) -> str:
        lines: list[str] = []
        with self._lock:
            for name in sorted(set(_HELP) | set(self._values)):
                kind, help_text = _HELP.get(name, ("untyped", name))
                lines.append(f"# HELP {name} {help_text}")
                lines.append(f"# TYPE {name} {kind}")
                series = self._values.get(name, {})
                if not series and kind == "counter":
                    lines.append(f"{name} 0")
                for labels, value in sorted(series.items()):
                    num = int(value) if float(value).is_integer() else value
                    lines.append(f"{name}{_fmt_labels(labels)} {num}")
        return "\n".join(lines) + "\n"
