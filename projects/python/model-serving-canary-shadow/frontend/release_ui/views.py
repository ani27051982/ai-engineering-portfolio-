# Author: Animesh Kumar Dubey

"""Pure functions that turn gateway responses into tables and labels for the pages.

Kept free of Streamlit calls so they can be unit tested on recorded response shapes.
"""

from __future__ import annotations

import json
import math
from typing import Any

import pandas as pd

GATE_LABELS = {
    "candidate_configured": "Candidate configured",
    "min_samples": "Minimum paired samples",
    "min_agreement": "Minimum agreement rate",
    "max_error_rate": "Maximum candidate error rate",
    "max_mean_probability_delta": "Maximum mean probability delta",
    "max_offline_auc_drop": "Maximum offline ROC AUC drop",
}

MODE_HELP = {
    "off": "Production serves every request; nothing else is scored.",
    "shadow": "Production serves every request; the candidate scores a copy that is only logged.",
    "canary": "A stable hash of the request id sends the canary percentage to the candidate.",
}


def percent(value: float | None, digits: int = 1) -> str:
    if value is None:
        return "n/a"
    return f"{value * 100:.{digits}f}%"


def number(value: Any, digits: int = 3) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, float):
        return f"{value:.{digits}f}"
    return str(value)


def version_stages(models: dict[str, Any], router: dict[str, Any] | None) -> pd.DataFrame:
    """One row per registered version with its stage and offline metrics, newest first."""
    production = models.get("production_version")
    history = list(models.get("production_history") or [])
    candidate = (router or {}).get("candidate_version")
    mode = (router or {}).get("mode", "off")
    rows = []
    for v in models.get("versions", []):
        version = v["version"]
        if version == production:
            stage = "production"
        elif version == candidate:
            stage = f"candidate ({mode})" if mode != "off" else "candidate (idle)"
        elif version in history:
            stage = "previous production"
        else:
            stage = "registered"
        metrics = v.get("metrics") or {}
        rows.append(
            {
                "version": version,
                "stage": stage,
                "description": v.get("description", ""),
                "accuracy": metrics.get("accuracy"),
                "roc_auc": metrics.get("roc_auc"),
                "f1": metrics.get("f1"),
                "test_rows": metrics.get("test_rows"),
                "created_at": v.get("created_at"),
            }
        )
    df = pd.DataFrame(
        rows,
        columns=["version", "stage", "description", "accuracy", "roc_auc", "f1", "test_rows", "created_at"],
    )
    if not df.empty:
        df["_n"] = df["version"].str.extract(r"(\d+)", expand=False).astype(float)
        df = df.sort_values("_n", ascending=False).drop(columns="_n").reset_index(drop=True)
    return df


def comparison_table(report: dict[str, Any]) -> pd.DataFrame:
    """Per version: role, traffic, errors and latency percentiles from /admin/compare."""
    roles = {report.get("production_version"): "production", report.get("candidate_version"): "candidate"}
    rows = []
    for version, stats in (report.get("versions") or {}).items():
        latency = stats.get("latency_ms") or {}
        rows.append(
            {
                "version": version,
                "role": roles.get(version, "other"),
                "served": stats.get("served", 0),
                "mirrored": stats.get("mirrored", 0),
                "errors": stats.get("errors", 0),
                "error_rate": stats.get("error_rate"),
                "latency_p50_ms": latency.get("p50"),
                "latency_p95_ms": latency.get("p95"),
            }
        )
    return pd.DataFrame(
        rows,
        columns=[
            "version",
            "role",
            "served",
            "mirrored",
            "errors",
            "error_rate",
            "latency_p50_ms",
            "latency_p95_ms",
        ],
    )


def traffic_split(report: dict[str, Any]) -> pd.DataFrame:
    """Share of answered requests per version in the current window (served copies only)."""
    table = comparison_table(report)
    if table.empty:
        return pd.DataFrame(columns=["version", "role", "served", "share"])
    total = int(table["served"].sum())
    out = table[["version", "role", "served"]].copy()
    out["share"] = out["served"] / total if total else 0.0
    return out.reset_index(drop=True)


def latency_long(report: dict[str, Any]) -> pd.DataFrame:
    """Latency percentiles in long form for a grouped bar chart."""
    rows = []
    for _, r in comparison_table(report).iterrows():
        for pct, col in (("p50", "latency_p50_ms"), ("p95", "latency_p95_ms")):
            value = r[col]
            if value is not None and not (isinstance(value, float) and math.isnan(value)):
                rows.append(
                    {
                        "version": f"{r['version']} ({r['role']})",
                        "percentile": pct,
                        "latency_ms": float(value),
                    }
                )
    return pd.DataFrame(rows, columns=["version", "percentile", "latency_ms"])


def _exact(value: Any) -> str:
    """Not cut to 4 digits: an error rate of 0.010033 fails a limit of 0.01."""
    return f"{value:g}" if isinstance(value, float) else number(value)


def gate_table(gates: dict[str, Any] | None) -> pd.DataFrame:
    rows = []
    for check in (gates or {}).get("checks", []):
        name = check.get("gate", "")
        rows.append(
            {
                "gate": GATE_LABELS.get(name, name),
                "result": "skipped" if check.get("skipped") else ("pass" if check.get("passed") else "fail"),
                "value": _exact(check.get("value")),
                "threshold": _exact(check.get("threshold")),
            }
        )
    return pd.DataFrame(rows, columns=["gate", "result", "value", "threshold"])


def failing_gates(gates: dict[str, Any] | None) -> list[str]:
    return [
        GATE_LABELS.get(c.get("gate", ""), c.get("gate", ""))
        for c in (gates or {}).get("checks", [])
        if not c.get("passed")
    ]


def audit_table(models: dict[str, Any]) -> pd.DataFrame:
    rows = []
    for a in models.get("release_audit") or []:
        details = a.get("details") or {}
        evidence = (
            ", ".join(f"{k} {v}" for k, v in details.items() if k != "window_id")
            if isinstance(details, dict)
            else str(details)
        )
        rows.append(
            {
                "at": a.get("at"),
                "action": a.get("action"),
                "from": a.get("from_version") or "",
                "to": a.get("to_version") or "",
                "actor": a.get("actor") or "",
                "evidence": evidence,
            }
        )
    return pd.DataFrame(rows, columns=["at", "action", "from", "to", "actor", "evidence"])


def parse_features(text: str) -> list[float]:
    """Accept a JSON array, a JSON object with ``features``, or comma or space separated numbers."""
    text = text.strip()
    if not text:
        raise ValueError("enter at least one feature value")
    if text[0] in "[{":
        try:
            data = json.loads(text)
        except json.JSONDecodeError as exc:
            raise ValueError(f"not valid JSON: {exc.msg}") from exc
        if isinstance(data, dict):
            data = data.get("features")
        if not isinstance(data, list):
            raise ValueError("expected a list of numbers or an object with a features list")
        values = data
    else:
        values = [p for p in text.replace(",", " ").split() if p]
    try:
        features = [float(v) for v in values]
    except (TypeError, ValueError) as exc:
        raise ValueError("every feature must be a number") from exc
    if not features:
        raise ValueError("enter at least one feature value")
    if any(math.isnan(f) or math.isinf(f) for f in features):
        raise ValueError("features must be finite numbers")
    return features


def request_ids(text: str, limit: int = 50) -> list[str]:
    ids = [p.strip() for p in text.replace(",", "\n").splitlines() if p.strip()]
    return list(dict.fromkeys(ids))[:limit]
