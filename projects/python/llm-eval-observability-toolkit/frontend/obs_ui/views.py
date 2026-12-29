# Pure functions that turn API bodies into tables and charts, so the pages stay thin and these
# can be unit tested without Streamlit.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

from collections import Counter
from typing import Any

import altair as alt
import pandas as pd


def overall_pass_rate(evals: dict[str, dict[str, Any]]) -> float | None:
    total = sum(e["total"] for e in evals.values())
    return round(sum(e["passed"] for e in evals.values()) / total, 4) if total else None


def totals(summary: dict[str, Any]) -> dict[str, Any]:
    groups = summary.get("groups", [])
    requests = sum(g["requests"] for g in groups)
    errors = sum(g["errors"] for g in groups)
    costs = [g["cost_usd"] for g in groups if g["cost_usd"] is not None]
    p95s = [g["latency_ms"]["p95"] for g in groups if g["latency_ms"]["p95"] is not None]
    evals: dict[str, dict[str, Any]] = {}
    for g in groups:
        for name, e in g["evals"].items():
            acc = evals.setdefault(name, {"total": 0, "passed": 0})
            acc["total"] += e["total"]
            acc["passed"] += e["passed"]
    return {
        "requests": requests,
        "errors": errors,
        "error_rate": round(errors / requests, 4) if requests else 0.0,
        "cost_usd": round(sum(costs), 8) if costs else None,
        "unpriced_requests": sum(g.get("unpriced_requests", 0) for g in groups),
        "worst_p95_ms": max(p95s) if p95s else None,
        "eval_pass_rate": overall_pass_rate(evals),
    }


def summary_frame(summary: dict[str, Any]) -> pd.DataFrame:
    rows = [
        {
            "group": g["key"],
            "requests": g["requests"],
            "errors": g["errors"],
            "error rate": g["error_rate"],
            "p50 ms": g["latency_ms"]["p50"],
            "p95 ms": g["latency_ms"]["p95"],
            "p99 ms": g["latency_ms"]["p99"],
            "input tokens": g["input_tokens"],
            "output tokens": g["output_tokens"],
            "cost USD": g["cost_usd"],
            "unpriced": g.get("unpriced_requests", 0),
            "eval pass rate": overall_pass_rate(g["evals"]),
        }
        for g in summary.get("groups", [])
    ]
    return pd.DataFrame(rows)


def eval_matrix(summary: dict[str, Any]) -> pd.DataFrame:
    rows = [
        {"group": g["key"], "evaluator": name, "pass rate": e["pass_rate"], "passed": e["passed"], "total": e["total"]}
        for g in summary.get("groups", [])
        for name, e in g["evals"].items()
    ]
    return pd.DataFrame(rows, columns=["group", "evaluator", "pass rate", "passed", "total"])


def p95_chart(summary: dict[str, Any]) -> alt.Chart:
    frame = summary_frame(summary)
    return (
        alt.Chart(frame)
        .mark_bar()
        .encode(
            x=alt.X("p95 ms:Q", title="p95 latency (ms)"),
            y=alt.Y("group:N", sort="-x", title=None),
            tooltip=["group", "requests", "p95 ms", "error rate"],
        )
    )


def traces_frame(traces: list[dict[str, Any]]) -> pd.DataFrame:
    rows = [
        {
            "trace": t["trace_id"],
            "start": t["start_time"],
            "app": t["app"],
            "route": t["route"],
            "name": t["name"],
            "status": t["status"],
            "duration ms": t["duration_ms"],
            "spans": t["span_count"],
            "cost USD": t["cost_usd"],
            "models": ", ".join(t["models"]),
        }
        for t in traces
    ]
    return pd.DataFrame(rows)


def waterfall_frame(trace: dict[str, Any]) -> pd.DataFrame:
    """One row per span; a repeated name is numbered, because the chart draws one line per label."""
    rows = []
    seen: Counter[str] = Counter()
    for order, s in enumerate(trace["spans"]):
        label = "· " * s["depth"] + s["name"]
        seen[label] += 1
        rows.append(
            {
                "order": order,
                "span": label if seen[label] == 1 else f"{label} ({seen[label]})",
                "kind": s["kind"],
                "start ms": s["offset_ms"],
                "end ms": round(s["offset_ms"] + s["duration_ms"], 3),
                "duration ms": s["duration_ms"],
                "status": s["status"],
                "span_id": s["span_id"],
            }
        )
    return pd.DataFrame(rows)


def waterfall_chart(trace: dict[str, Any]) -> alt.Chart:
    frame = waterfall_frame(trace)
    return (
        alt.Chart(frame)
        .mark_bar()
        .encode(
            x=alt.X("start ms:Q", title="ms since the trace started"),
            x2="end ms:Q",
            y=alt.Y("span:N", sort=alt.SortField("order"), title=None),
            color=alt.Color("kind:N", title="kind"),
            tooltip=["span", "kind", "start ms", "duration ms", "status"],
        )
    )


def evals_frame(trace: dict[str, Any]) -> pd.DataFrame:
    rows = [
        {
            "span": s["name"],
            "evaluator": e["evaluator"],
            "passed": e["passed"],
            "score": e["score"],
            "reason": e["reason"],
        }
        for s in trace["spans"]
        for e in s["evals"]
    ]
    return pd.DataFrame(rows, columns=["span", "evaluator", "passed", "score", "reason"])


def alerts_frame(alerts: list[dict[str, Any]]) -> pd.DataFrame:
    rows = [
        {
            "rule": a["rule"],
            "state": a["state"],
            "severity": a["severity"],
            "value": a["value"],
            "threshold": a["threshold"],
            "started": a["started_at"],
            "fired": a["fired_at"],
            "resolved": a["resolved_at"],
            "summary": a["summary"],
        }
        for a in alerts
    ]
    return pd.DataFrame(rows)


def checks_frame(verdict: dict[str, Any]) -> pd.DataFrame:
    rows = [
        {
            "check": c["name"],
            "baseline": c["baseline"],
            "candidate": c["candidate"],
            "change": c["change"],
            "limit": c["limit"],
            "result": "pass" if c["passed"] else "FAIL",
        }
        for c in verdict["checks"]
    ]
    return pd.DataFrame(rows)


def plain(text: str) -> str:
    """A run id for a markdown element: clients choose it, and markdown would load a picture it links to."""
    return text.replace("\\", "\\\\").replace("[", "\\[")


def runs_frame(runs: list[dict[str, Any]]) -> pd.DataFrame:
    """One row per stored report; one that lacks numbers is listed with gaps and must not hide the others."""
    rows = []
    for r in runs:
        s = r["summary"]
        rows.append(
            {
                "run": r["run_id"],
                "model": r["model"],
                "items passed": f"{s.get('items_passed', '?')}/{s.get('items', '?')}",
                "pass rate": s.get("pass_rate"),
                "judge mean": s.get("judge_mean_score"),
                "cost USD": s.get("cost_usd"),
                "p95 ms": (s.get("latency_ms") or {}).get("p95"),
                "created": r["created_at"],
            }
        )
    return pd.DataFrame(rows)


def failed_items_frame(report: dict[str, Any]) -> pd.DataFrame:
    rows = []
    for item in report["items"]:
        if item["passed"]:
            continue
        failed = [r for r in item["results"] if not r["passed"] and r["evaluator"] != "latency_slo"]
        rows.append(
            {
                "item": item["id"],
                "route": item["route"],
                "failed evaluators": ", ".join(r["evaluator"] for r in failed),
                "first reason": failed[0]["reason"] if failed else "",
                "completion": item["completion"][:160],
            }
        )
    return pd.DataFrame(rows, columns=["item", "route", "failed evaluators", "first reason", "completion"])
