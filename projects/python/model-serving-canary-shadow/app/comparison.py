# Author: Animesh Kumar Dubey

"""In-memory prediction log and the production vs candidate comparison report.

``build_report`` is the reference implementation; ``app.pg_log`` computes the same
report in SQL over the Postgres prediction log shared by every replica.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

import numpy as np


@dataclass(frozen=True)
class PredictionRecord:
    request_id: str  # one per POST /predict call: pairs the versions that scored it
    version: str
    role: str  # "served" or "mirror"
    route: str
    prediction: int | None
    probability: float | None
    latency_ms: float
    error: str | None = None
    ts: float = field(default_factory=time.time)
    # Comparison window the record belongs to (see RouterState.window_id), the model
    # name and the replica that scored it. Empty in the original single process setup.
    window_id: str = ""
    model_name: str = ""
    replica: str = ""
    caller_id: str = ""  # the id the caller sent; it only decides the canary bucket


class PredictionLog:
    """Bounded, thread safe ring buffer of prediction records."""

    def __init__(self, capacity: int = 10_000) -> None:
        self._records: deque[PredictionRecord] = deque(maxlen=capacity)
        self._lock = threading.Lock()

    def add(self, record: PredictionRecord) -> None:
        with self._lock:
            self._records.append(record)

    def clear(self) -> None:
        with self._lock:
            self._records.clear()

    def snapshot(self) -> list[PredictionRecord]:
        with self._lock:
            return list(self._records)

    def __len__(self) -> int:
        return len(self._records)


def _percentile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    return round(float(np.percentile(values, q)), 3)


def _version_stats(records: list[PredictionRecord]) -> dict[str, Any]:
    latencies = [r.latency_ms for r in records if r.error is None]
    errors = sum(1 for r in records if r.error is not None)
    total = len(records)
    return {
        "requests": total,
        "served": sum(1 for r in records if r.role == "served"),
        "mirrored": sum(1 for r in records if r.role == "mirror"),
        "errors": errors,
        "error_rate": errors / total if total else 0.0,
        "latency_ms": {"p50": _percentile(latencies, 50), "p95": _percentile(latencies, 95)},
    }


def rounded(report: dict[str, Any]) -> dict[str, Any]:
    """The report for people: rates with 4 digits. The gates get the exact values."""
    def four(value: float | None) -> float | None:
        return None if value is None else round(value, 4)

    versions = {v: s | {"error_rate": four(s["error_rate"])}
                for v, s in report["versions"].items()}
    return report | {"agreement_rate": four(report["agreement_rate"]), "versions": versions,
                     "mean_probability_delta": four(report["mean_probability_delta"])}


def build_report(
    records: list[PredictionRecord], production: str | None, candidate: str | None
) -> dict[str, Any]:
    """Compare production and candidate over requests that both versions scored."""
    by_version: dict[str, list[PredictionRecord]] = {}
    for rec in records:
        by_version.setdefault(rec.version, []).append(rec)

    versions = {v: _version_stats(by_version.get(v, [])) for v in (production, candidate) if v}

    agreement_rate = None
    mean_delta = None
    paired = 0
    if production and candidate:
        prod_ok = {
            r.request_id: r for r in by_version.get(production, []) if r.error is None
        }
        cand_ok = {
            r.request_id: r for r in by_version.get(candidate, []) if r.error is None
        }
        common = prod_ok.keys() & cand_ok.keys()
        paired = len(common)
        if paired:
            agree = sum(1 for k in common if prod_ok[k].prediction == cand_ok[k].prediction)
            deltas = [abs(prod_ok[k].probability - cand_ok[k].probability) for k in common]
            agreement_rate = agree / paired
            mean_delta = float(np.mean(deltas))

    return {
        "production_version": production,
        "candidate_version": candidate,
        "logged_records": len(records),
        "paired_samples": paired,
        "agreement_rate": agreement_rate,
        "mean_probability_delta": mean_delta,
        "versions": versions,
    }
