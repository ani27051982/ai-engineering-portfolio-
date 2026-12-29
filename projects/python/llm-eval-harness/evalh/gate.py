# Author: Animesh Kumar Dubey

"""Regression gate: compare a run against a stored baseline and decide pass or fail.

The gate passes only what was measured. Besides a regression it fails on everything that leaves a hole in the
comparison: another suite, a case or a judge score of the baseline that is missing from the run, a trial
without a result, a trial the judge could not grade, a run or a baseline that stopped half-way. What only the
new run has (a new case, a judge added to a case) is a note: there is nothing to compare it with yet, and with
--baseline-from-db the run that brings it has to pass before it can be the next baseline. Input that is not a
run at all (no cases, no trials, NaN) is a GateInputError, which the command line reports as exit 2.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any

from .report import one_line, trial_errors


class GateInputError(ValueError):
    """A run or a baseline that cannot be compared because it is not a complete record."""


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


def _count(value: Any, least: int) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= least


def _score_ok(value: Any) -> bool:
    return value is None or (isinstance(value, (int, float)) and not isinstance(value, bool)
                             and math.isfinite(value) and 1 <= value <= 5)


def check_run(run: Any, what: str) -> dict[str, Any]:
    """The run itself when it has what the gate reads, else GateInputError saying what is wrong with it."""
    def refuse(why: str) -> GateInputError:
        return GateInputError(f"{what} cannot be gated: {why}")

    if not isinstance(run, dict):
        raise refuse("it is not a JSON object")
    cases, summary = run.get("cases"), run.get("summary")
    if not isinstance(run.get("suite"), str) or not run["suite"]:
        raise refuse("it names no suite")
    if not isinstance(cases, list) or not cases:
        raise refuse("it has no cases")
    if not isinstance(summary, dict) or not _score_ok(summary.get("mean_judge_score")):
        raise refuse("it has no usable summary")
    seen = set()
    for c in cases:
        if not isinstance(c, dict) or not isinstance(c.get("id"), str) or not isinstance(c.get("critical"), bool):
            raise refuse("a case has no id or no critical flag")
        if c["id"] in seen:
            raise refuse(f"case {c['id']} is in it twice")
        seen.add(c["id"])
        if not _count(c.get("trials"), 1) or not _count(c.get("passed"), 0) or c["passed"] > c["trials"]:
            raise refuse(f"case {c['id']} has no valid trial counts ({c.get('passed')!r} of {c.get('trials')!r})")
        if not _score_ok(c.get("mean_judge_score")):
            raise refuse(f"case {c['id']} has a judge score of {c['mean_judge_score']!r}")
    return run


def holes(run: dict[str, Any]) -> list[str]:
    """What a run that check_run accepts did not measure, as reasons for the gate."""
    s, cases, out = run["summary"], run["cases"], []
    recorded = [c["trial_results"] for c in cases if isinstance(c.get("trial_results"), list)]
    errors = max(s.get("trial_errors") or 0, trial_errors(run) if len(recorded) == len(cases) else 0)
    if errors:
        out.append(f"{errors} trial(s) have no result")
    ungraded = max(s.get("judge_errors") or 0, sum(c.get("judge_errors") or 0 for c in cases))
    if ungraded:
        out.append(f"the judge could not grade {ungraded} trial(s)")
    lost = [c["id"] for c in cases if isinstance(c.get("trial_results"), list)
            and len(c["trial_results"]) != c["trials"]]
    if lost:
        out.append(f"{len(lost)} case(s) do not hold every trial they count: {', '.join(lost)}")
    planned = run.get("trials") if _count(run.get("trials"), 1) else 0
    short = [f"{c['id']} ({c['trials']} of {planned})" for c in cases if c["trials"] < planned]
    if short:
        out.append(f"{len(short)} case(s) have fewer trials than the run planned: {', '.join(short)}")
    return out


def _rate(run: dict[str, Any]) -> float:
    """The pass rate from the counts of the cases, not from the summary beside them."""
    return round(sum(c["passed"] for c in run["cases"]) / sum(c["trials"] for c in run["cases"]), 4)


def compare(current: dict[str, Any], baseline: dict[str, Any], thr: GateThresholds) -> GateResult:
    check_run(baseline, "the baseline")
    check_run(current, "the run")
    failures: list[str] = []
    notes: list[str] = []
    if current["suite"] != baseline["suite"]:
        failures.append(f"the baseline is of another suite: {baseline['suite']!r}, this run is of {current['suite']!r}")
    failures += [f"this run is incomplete: {hole}" for hole in holes(current)]
    failures += [f"the baseline is incomplete, record a new one: {hole}" for hole in holes(baseline)]
    for key in ("target", "agent_llm", "judge", "trials"):
        if key in baseline and current.get(key) != baseline[key]:
            notes.append(f"{key} differs: baseline {baseline[key]!r}, current {current.get(key)!r}")

    base_cases = {c["id"]: c for c in baseline["cases"]}
    cur_cases = {c["id"]: c for c in current["cases"]}
    rows, removed, added, judge_lost, judge_new = [], [], [], [], []
    crit_base = crit_now = 0
    for cid in list(base_cases) + [c for c in cur_cases if c not in base_cases]:
        b, c = base_cases.get(cid), cur_cases.get(cid)
        # Critical on either side: dropping the flag in the change that breaks the case does not help.
        critical = any(x is not None and x["critical"] for x in (b, c))
        row = {"id": cid, "critical": critical,
               "baseline": f"{b['passed']}/{b['trials']}" if b else "-",
               "current": f"{c['passed']}/{c['trials']}" if c else "-",
               "delta": None, "verdict": "unchanged"}
        guarded = critical and b is not None and b["passed"] == b["trials"]
        crit_base += guarded
        if b is None:
            row["verdict"] = "new case"
            added.append(cid)
        elif c is None:
            row["verdict"] = "removed"
            removed.append(f"{cid} (critical)" if critical else cid)
        else:
            crit_now += guarded and c["passed"] == c["trials"]
            delta = round(c["passed"] / c["trials"] - b["passed"] / b["trials"], 4)
            row["delta"] = delta
            if delta < 0:
                row["verdict"] = "regressed"
                if guarded:
                    row["verdict"] = "REGRESSED (critical)"
                    failures.append(f"critical case {cid} passed in the baseline and now passes "
                                    f"{c['passed']}/{c['trials']} trials")
            elif delta > 0:
                row["verdict"] = "improved"
            if (b.get("mean_judge_score") is None) != (c.get("mean_judge_score") is None):
                (judge_new if b.get("mean_judge_score") is None else judge_lost).append(cid)
        rows.append(row)
    if removed:
        failures.append(f"{len(removed)} case(s) of the baseline are not in this run: {', '.join(removed)}")
    if added:
        notes.append(f"{len(added)} new case(s) have no baseline to compare with yet: {', '.join(added)}")

    metrics = []
    base_rate, cur_rate = _rate(baseline), _rate(current)
    pr_drop = round(base_rate - cur_rate, 4)
    pr_ok = pr_drop <= thr.max_pass_rate_drop
    metrics.append({"metric": "pass rate", "baseline": base_rate, "current": cur_rate,
                    "change": -pr_drop, "limit": f"drop <= {thr.max_pass_rate_drop}", "ok": pr_ok})
    if not pr_ok:
        failures.append(f"pass rate dropped by {pr_drop:.4f} (limit {thr.max_pass_rate_drop})")
    if base_rate == 0:
        failures.append("no trial passed in the baseline, so it cannot show a regression")

    bj, cj = baseline["summary"].get("mean_judge_score"), current["summary"].get("mean_judge_score")
    if bj is not None and cj is not None:
        j_drop = round(bj - cj, 3)
        j_ok = j_drop <= thr.max_judge_drop
        metrics.append({"metric": "mean judge score", "baseline": bj, "current": cj,
                        "change": -j_drop, "limit": f"drop <= {thr.max_judge_drop}", "ok": j_ok})
        if not j_ok:
            failures.append(f"mean judge score dropped by {j_drop:.3f} (limit {thr.max_judge_drop})")
        if judge_lost:
            failures.append(f"{len(judge_lost)} case(s) with a judge score in the baseline have none in this run: "
                            f"{', '.join(judge_lost)}")
        if judge_new:
            notes.append(f"{len(judge_new)} case(s) have a judge score in this run and none in the baseline: "
                         f"{', '.join(judge_new)}")
    elif bj is not None:
        failures.append("the baseline has judge scores but this run has none")
    elif cj is not None:
        notes.append("this run has judge scores but the baseline has none, so they are not compared")

    metrics.append({"metric": "critical cases passing", "baseline": crit_base, "current": crit_now,
                    "change": crit_now - crit_base, "limit": "no regressions", "ok": crit_now == crit_base})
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
    lines += [f"  - {one_line(f)}" for f in result.failures]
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
        out += ["", *[f"- {one_line(f)}" for f in result.failures]]
    return "\n".join(out)
