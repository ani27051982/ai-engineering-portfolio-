# Author: Animesh Kumar Dubey

"""Pure helpers that turn API bodies into tables and labels. No Streamlit calls: tested directly."""

from __future__ import annotations

from typing import Any

import pandas as pd

STATUS_ORDER = {"fail": 0, "flaky": 1, "pass": 2}
VERDICT_ORDER = {"REGRESSED (critical)": 0, "regressed": 1, "removed": 2, "new case": 3, "improved": 4}


def percent(value: float | None, digits: int = 1) -> str:
    return "n/a" if value is None else f"{value * 100:.{digits}f}%"


def plain(value: float | None) -> str:
    return "n/a" if value is None else str(value)


def score(value: float | None) -> str:
    return "n/a" if value is None else f"{value:.2f}"


def gate_label(gate: dict[str, Any] | None) -> str:
    if not gate or not gate.get("evaluated"):
        return "not evaluated"
    return "pass" if gate.get("passed") else "FAIL"


def short_sha(sha: str | None) -> str:
    return (sha or "")[:8]


def run_label(run: dict[str, Any]) -> str:
    when = (run.get("completed_at") or "")[:16].replace("T", " ")
    rate = percent(run.get("summary", {}).get("pass_rate"))
    return f"{run['run_id']} | {run['target']} | {when} | {rate}"


def _when(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, utc=True, errors="coerce", format="ISO8601")


def runs_table(runs: list[dict[str, Any]]) -> pd.DataFrame:
    rows = [
        {
            "run_id": r["run_id"],
            "suite": r["suite"],
            "target": r["target"],
            "completed_at": r.get("completed_at"),
            "pass_rate": r["summary"].get("pass_rate"),
            "judge_score": r["summary"].get("mean_judge_score"),
            "cases_failed": r["summary"].get("cases_failed"),
            "cases_flaky": r["summary"].get("cases_flaky"),
            "gate": gate_label(r.get("gate")),
            "git_sha": short_sha(r.get("git_sha")),
            "branch": r.get("branch") or "",
        }
        for r in runs
    ]
    frame = pd.DataFrame(rows, columns=list(rows[0]) if rows else ["run_id"])
    if rows:
        frame["completed_at"] = _when(frame["completed_at"])
    return frame


def latest_per_agent(runs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The newest run of each (suite, target), keeping the API's newest-first order."""
    seen: set[tuple[str, str]] = set()
    latest = []
    for r in runs:
        key = (r["suite"], r["target"])
        if key not in seen:
            seen.add(key)
            latest.append(r)
    return latest


def cases_table(cases: list[dict[str, Any]]) -> pd.DataFrame:
    rows = [
        {
            "case": c["id"],
            "status": c["status"],
            "critical": c["critical"],
            "trials passed": f"{c['passed']}/{c['trials']}",
            "pass_rate": c["pass_rate"],
            "judge_score": c.get("mean_judge_score"),
            "tags": ", ".join(c.get("tags") or []),
            "first failure": (c.get("failures") or [""])[0],
        }
        for c in sorted(cases, key=lambda c: (STATUS_ORDER.get(c["status"], 3), not c["critical"]))
    ]
    return pd.DataFrame(rows, columns=list(rows[0]) if rows else ["case"])


def by_tag_table(summary: dict[str, Any]) -> pd.DataFrame:
    rows = [{"tag": tag, **v} for tag, v in sorted((summary.get("by_tag") or {}).items())]
    return pd.DataFrame(rows, columns=["tag", "trials", "passed", "pass_rate"])


def checks_table(trials: list[dict[str, Any]]) -> pd.DataFrame:
    rows = [
        {"trial": t["trial"], "check": c["type"], "passed": c["passed"], "reason": c.get("reason") or ""}
        for t in trials
        for c in t["checks"]
    ]
    return pd.DataFrame(rows, columns=["trial", "check", "passed", "reason"])


def judge_table(trials: list[dict[str, Any]]) -> pd.DataFrame:
    rows = [
        {
            "trial": t["trial"],
            "score": (t.get("judge") or {}).get("score"),
            "reason": (t.get("judge") or {}).get("reason") or "",
            "error": (t.get("judge") or {}).get("error") or "",
            "cache": (t.get("judge") or {}).get("cache") or "",
        }
        for t in trials
        if t.get("judge")
    ]
    return pd.DataFrame(rows, columns=["trial", "score", "reason", "error", "cache"])


def tool_calls(trace: dict[str, Any]) -> pd.DataFrame:
    rows = [
        {"tool": c.get("name"), "args": c.get("args"), "error": c.get("error") or ""}
        for c in trace.get("tool_calls") or []
    ]
    return pd.DataFrame(rows, columns=["tool", "args", "error"])


def trend_frame(points: list[dict[str, Any]]) -> pd.DataFrame:
    cols = ["run_id", "target", "completed_at", "pass_rate", "mean_judge_score", "gate"]
    rows = [
        {
            "run_id": p["run_id"],
            "target": p["target"],
            "completed_at": p["completed_at"],
            "pass_rate": p["pass_rate"],
            "mean_judge_score": p.get("mean_judge_score"),
            "gate": gate_label({"evaluated": p.get("gate_evaluated"), "passed": p.get("gate_passed")}),
        }
        for p in points
    ]
    frame = pd.DataFrame(rows, columns=cols)
    if rows:
        frame["completed_at"] = _when(frame["completed_at"])
    return frame


def case_trend_frame(rows: list[dict[str, Any]]) -> pd.DataFrame:
    """One row per (case, run); ``run`` is numbered oldest first so the heat map reads left to right."""
    frame = pd.DataFrame(
        rows, columns=["case_id", "critical", "run_id", "target", "completed_at", "pass_rate", "status"]
    )
    if frame.empty:
        return frame
    order = frame.drop_duplicates("run_id").sort_values(["completed_at", "run_id"])["run_id"].tolist()
    frame["run"] = frame["run_id"].map({rid: f"{i + 1}. {rid}" for i, rid in enumerate(order)})
    frame["case"] = frame["case_id"] + frame["critical"].map({True: " (critical)", False: ""})
    return frame


def unstable_cases(frame: pd.DataFrame) -> list[str]:
    """Cases whose pass rate changed across the runs shown."""
    if frame.empty:
        return []
    spread = frame.groupby("case_id")["pass_rate"].agg(lambda s: s.max() - s.min())
    return sorted(spread[spread > 0].index)


def diff_table(rows: list[dict[str, Any]], changed_only: bool = False) -> pd.DataFrame:
    keep = [r for r in rows if not changed_only or r["verdict"] != "unchanged"]
    keep.sort(key=lambda r: (VERDICT_ORDER.get(r["verdict"], 5), r["id"]))
    frame = pd.DataFrame(keep, columns=["id", "critical", "baseline", "current", "delta", "verdict"])
    return frame.rename(columns={"id": "case", "baseline": "base", "current": "head"})


def metrics_table(metrics: list[dict[str, Any]]) -> pd.DataFrame:
    return pd.DataFrame(metrics, columns=["metric", "baseline", "current", "change", "limit", "ok"])
