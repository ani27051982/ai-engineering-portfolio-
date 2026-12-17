# Author: Animesh Kumar Dubey

"""Regression gate: compare a run against a stored baseline and decide pass or fail."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class GateThresholds:
    max_pass_rate_drop: float = 0.05   # absolute drop in overall trial pass rate
    max_judge_drop: float = 0.25       # absolute drop in mean judge score (1 to 5 scale)


@dataclass
class GateResult:
    passed: bool
    failures: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    rows: list[dict[str, Any]] = field(default_factory=list)
    metrics: list[dict[str, Any]] = field(default_factory=list)


def compare(current: dict[str, Any], baseline: dict[str, Any], thr: GateThresholds) -> GateResult:
    failures: list[str] = []
    notes: list[str] = []
    for key in ("suite", "judge", "trials"):
        if current.get(key) != baseline.get(key):
            notes.append(f"{key} differs: baseline {baseline.get(key)!r}, current {current.get(key)!r}")

    base_cases = {c["id"]: c for c in baseline["cases"]}
    cur_cases = {c["id"]: c for c in current["cases"]}
    rows = []
    for cid in list(base_cases) + [c for c in cur_cases if c not in base_cases]:
        b, c = base_cases.get(cid), cur_cases.get(cid)
        critical = bool((c or b)["critical"])
        row = {"id": cid, "critical": critical,
               "baseline": f"{b['passed']}/{b['trials']}" if b else "-",
               "current": f"{c['passed']}/{c['trials']}" if c else "-",
               "delta": None, "verdict": "unchanged"}
        if b is None:
            row["verdict"] = "new case"
        elif c is None:
            row["verdict"] = "removed"
            if critical:
                notes.append(f"critical case {cid} is in the baseline but not in this run")
        else:
            delta = round(c["pass_rate"] - b["pass_rate"], 4)
            row["delta"] = delta
            if delta < 0:
                row["verdict"] = "regressed"
                if critical and b["status"] == "pass":
                    row["verdict"] = "REGRESSED (critical)"
                    failures.append(f"critical case {cid} passed in the baseline and now passes "
                                    f"{c['passed']}/{c['trials']} trials")
            elif delta > 0:
                row["verdict"] = "improved"
        rows.append(row)

    bs, cs = baseline["summary"], current["summary"]
    metrics = []
    pr_drop = round(bs["pass_rate"] - cs["pass_rate"], 4)
    pr_ok = pr_drop <= thr.max_pass_rate_drop
    metrics.append({"metric": "pass rate", "baseline": bs["pass_rate"], "current": cs["pass_rate"],
                    "change": -pr_drop, "limit": f"drop <= {thr.max_pass_rate_drop}", "ok": pr_ok})
    if not pr_ok:
        failures.append(f"pass rate dropped by {pr_drop:.4f} (limit {thr.max_pass_rate_drop})")

    bj, cj = bs.get("mean_judge_score"), cs.get("mean_judge_score")
    if bj is not None and cj is not None:
        j_drop = round(bj - cj, 3)
        j_ok = j_drop <= thr.max_judge_drop
        metrics.append({"metric": "mean judge score", "baseline": bj, "current": cj,
                        "change": -j_drop, "limit": f"drop <= {thr.max_judge_drop}", "ok": j_ok})
        if not j_ok:
            failures.append(f"mean judge score dropped by {j_drop:.3f} (limit {thr.max_judge_drop})")
    elif bj is not None:
        notes.append("baseline has judge scores but this run has none")

    crit_base = [c for c in baseline["cases"] if c["critical"] and c["status"] == "pass" and c["id"] in cur_cases]
    crit_now = sum(1 for c in crit_base if cur_cases.get(c["id"], {}).get("status") == "pass")
    metrics.append({"metric": "critical cases passing", "baseline": len(crit_base), "current": crit_now,
                    "change": crit_now - len(crit_base), "limit": "no regressions",
                    "ok": crit_now == len(crit_base)})
    return GateResult(not failures, failures, notes, rows, metrics)


def _fmt(v: Any) -> str:
    if v is None:
        return "-"
    if isinstance(v, float):
        return f"{v:+.3f}" if v < 0 or v > 0 else "0.000"
    return str(v)


def _num(v: Any) -> str:
    return f"{v:.3f}" if isinstance(v, float) else str(v)


def format_text(result: GateResult, baseline_name: str = "baseline") -> str:
    changed = [r for r in result.rows if r["verdict"] != "unchanged"]
    lines = [f"Regression gate vs {baseline_name}", ""]
    if changed:
        w = max(len(r["id"]) for r in changed) + 2
        lines.append(f"{'Case':<{w}}{'Crit':<6}{'Baseline':<10}{'Current':<10}{'Change':<9}Verdict")
        for r in changed:
            lines.append(f"{r['id']:<{w}}{'yes' if r['critical'] else '':<6}{r['baseline']:<10}{r['current']:<10}"
                         f"{_fmt(r['delta']):<9}{r['verdict']}")
        lines.append("")
    lines.append(f"{len(result.rows) - len(changed)} case(s) unchanged, {len(changed)} changed")
    lines += ["", f"{'Metric':<24}{'Baseline':<10}{'Current':<10}{'Change':<9}{'Limit':<16}Result"]
    for m in result.metrics:
        change = m["change"]
        change_s = f"{change:+d}" if isinstance(change, int) else _fmt(float(change))
        lines.append(f"{m['metric']:<24}{_num(m['baseline']):<10}{_num(m['current']):<10}{change_s:<9}{m['limit']:<16}"
                     f"{'ok' if m['ok'] else 'FAIL'}")
    lines.append("")
    for n in result.notes:
        lines.append(f"note: {n}")
    lines.append(f"Gate: {'PASS' if result.passed else 'FAIL'}")
    lines += [f"  - {f}" for f in result.failures]
    return "\n".join(lines)


def format_markdown(result: GateResult, baseline_name: str = "baseline") -> str:
    out = [f"## Regression gate: {'PASS' if result.passed else 'FAIL'}", "", f"Compared with `{baseline_name}`.", "",
           "| Metric | Baseline | Current | Limit | Result |", "|--------|----------|---------|-------|--------|"]
    out += [f"| {m['metric']} | {_num(m['baseline'])} | {_num(m['current'])} | {m['limit']} "
            f"| {'ok' if m['ok'] else 'FAIL'} |" for m in result.metrics]
    changed = [r for r in result.rows if r["verdict"] != "unchanged"]
    if changed:
        out += ["", "| Case | Critical | Baseline | Current | Verdict |",
                "|------|----------|----------|---------|---------|"]
        out += [f"| {r['id']} | {'yes' if r['critical'] else ''} | {r['baseline']} | {r['current']} | {r['verdict']} |"
                for r in changed]
    if result.failures:
        out += ["", *[f"- {f}" for f in result.failures]]
    return "\n".join(out)
