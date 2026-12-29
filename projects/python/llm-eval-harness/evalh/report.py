# Author: Animesh Kumar Dubey

"""Aggregation and report rendering: results JSON, Markdown summary, JUnit XML, console table."""

from __future__ import annotations

import json
import math
import re
import xml.etree.ElementTree as ET
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean
from typing import Any

from . import __version__


def _r(x: float | None, nd: int = 4) -> float | None:
    return None if x is None else round(x, nd)


def percentile(values: list[float], p: float) -> float | None:
    """Nearest-rank percentile."""
    if not values:
        return None
    ordered = sorted(values)
    k = max(0, min(len(ordered) - 1, math.ceil(p / 100 * len(ordered)) - 1))
    return ordered[k]


def _dedupe(items: list[str]) -> list[str]:
    return list(dict.fromkeys(items))


def is_trial_error(trial: dict[str, Any]) -> bool:
    """A trial that measured nothing: the agent crashed or could not be reached, no result came back
    (dead-lettered, timed out), or a check could not be evaluated. It counts as failed."""
    return bool((trial.get("trace") or {}).get("error")) or any(f.startswith("error: ") for f in trial["failures"])


def trial_errors(results: dict[str, Any]) -> int:
    """How many trials of a run measured nothing. The one definition for reports, history and the gate."""
    return sum(is_trial_error(t) for c in results["cases"] for t in c["trial_results"])


# Control characters, which XML 1.0 forbids in part, break a table row or start a terminal escape sequence.
_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f\u2028\u2029\ud800-\udfff\ufffe\uffff]+")


def one_line(text: str) -> str:
    """Text from an agent or a provider, safe for a console line, a table row and XML."""
    return _CONTROL.sub(" ", text)


def _cell(text: str) -> str:
    return one_line(text).replace("|", "\\|")


def aggregate(meta: dict[str, Any], cases: list[Any], per_case: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    case_rows, all_trials, scores = [], [], []
    by_tag: dict[str, dict[str, int]] = {}
    for case in cases:
        trials = per_case[case.id]
        all_trials += trials
        passed = sum(t["passed"] for t in trials)
        case_scores = [t["judge"]["score"] for t in trials if t["judge"] and t["judge"]["score"] is not None]
        scores += case_scores
        status = "pass" if passed == len(trials) else "fail" if passed == 0 else "flaky"
        case_rows.append({
            "id": case.id,
            "tags": case.tags,
            "critical": case.critical,
            "trials": len(trials),
            "passed": passed,
            "pass_rate": _r(passed / len(trials)),
            "status": status,
            "mean_judge_score": _r(mean(case_scores), 3) if case_scores else None,
            "judge_errors": sum(bool(t["judge"] and t["judge"]["error"]) for t in trials),
            "failures": _dedupe([f for t in trials for f in t["failures"]]),
            "mean_latency_ms": _mean_latency(trials),
            "trial_results": trials,
        })
        for tag in case.tags or ["untagged"]:
            agg = by_tag.setdefault(tag, {"trials": 0, "passed": 0})
            agg["trials"] += len(trials)
            agg["passed"] += passed
    # A trial without a result has no latency and no tokens: counted as 0 it would make an outage look fast.
    measured = [t for t in all_trials if not is_trial_error(t)]
    latencies = [t["trace"]["latency_ms"] for t in measured]
    tokens = [t["trace"]["total_tokens"] for t in measured]
    trials_passed = sum(t["passed"] for t in all_trials)
    summary = {
        "cases": len(case_rows),
        "trials": len(all_trials),
        "trials_passed": trials_passed,
        "pass_rate": _r(trials_passed / len(all_trials)),
        "cases_passed": sum(c["status"] == "pass" for c in case_rows),
        "cases_flaky": sum(c["status"] == "flaky" for c in case_rows),
        "cases_failed": sum(c["status"] == "fail" for c in case_rows),
        "critical_cases": sum(c["critical"] for c in case_rows),
        "critical_not_passing": [c["id"] for c in case_rows if c["critical"] and c["status"] != "pass"],
        "mean_judge_score": _r(mean(scores), 3) if scores else None,
        "judge_scored": len(scores),
        "judge_errors": sum(c["judge_errors"] for c in case_rows),
        "trial_errors": len(all_trials) - len(measured),
        "by_tag": {tag: {**v, "pass_rate": _r(v["passed"] / v["trials"])} for tag, v in sorted(by_tag.items())},
        "latency_ms": {"p50": percentile(latencies, 50), "p95": percentile(latencies, 95)},
        "tokens": {"total": sum(tokens), "mean_per_trial": _r(mean(tokens), 1) if tokens else None,
                   "estimated": any(t["trace"]["tokens_estimated"] for t in all_trials)},
    }
    cache = Counter(t["judge"]["cache"] for t in all_trials if t["judge"] and t["judge"].get("cache"))
    if cache:  # only when a judge cache was in use, so runs without Redis keep their exact shape
        summary["judge_cache"] = {"hits": cache["hit"], "misses": cache["miss"], "unavailable": cache["unavailable"]}
    return {
        **meta,
        "harness_version": __version__,
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "summary": summary,
        "cases": case_rows,
    }


def _mean_latency(trials: list[dict[str, Any]]) -> float | None:
    measured = [t["trace"]["latency_ms"] for t in trials if not is_trial_error(t)]
    return _r(mean(measured), 3) if measured else None


BASELINE_CASE_KEYS = ("id", "tags", "critical", "trials", "passed", "pass_rate", "status", "mean_judge_score")


def to_baseline(results: dict[str, Any]) -> dict[str, Any]:
    """A compact, stable snapshot: no traces, timestamps or latencies, so re-running it gives no diff.
    Trial errors are left out too: `evalh baseline` refuses a run that has any."""
    left_out = ("latency_ms", "judge_cache", "trial_errors")
    summary = {k: v for k, v in results["summary"].items() if k not in left_out}
    return {
        "suite": results["suite"],
        "target": results["target"],
        "agent_llm": results.get("agent_llm", ""),
        "judge": results["judge"],
        "trials": results["trials"],
        "seed": results["seed"],
        "summary": summary,
        "cases": [{k: c[k] for k in BASELINE_CASE_KEYS} for c in results["cases"]],
    }


def write_json(data: dict[str, Any], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def _ms(x: float | None) -> str:
    return "n/a" if x is None else f"{x} ms"


def _fmt_score(x: float | None) -> str:
    return "n/a" if x is None else f"{x:.2f}"


def console_summary(results: dict[str, Any]) -> str:
    s = results["summary"]
    width = max(len(c["id"]) for c in results["cases"]) + 2
    lines = [
        f"Suite {results['suite']}  target={results['target']}  trials={results['trials']}  seed={results['seed']}",
        f"Agent LLM: {results['agent_llm']}",
        f"Judge: {results['judge']}",
        "",
        f"{'Case':<{width}}{'Crit':<6}{'Passed':<8}{'Status':<8}{'Judge':<7}First failure",
    ]
    for c in results["cases"]:
        fail = one_line(c["failures"][0]) if c["failures"] else ""
        fail = fail if len(fail) <= 70 else fail[:67] + "..."
        lines.append(f"{c['id']:<{width}}{'yes' if c['critical'] else '':<6}{c['passed']}/{c['trials']:<6}"
                     f"{c['status']:<8}{_fmt_score(c['mean_judge_score']):<7}{fail}")
    lines += [
        "",
        f"Pass rate {s['pass_rate']:.3f} ({s['trials_passed']}/{s['trials']} trials)  "
        f"cases: {s['cases_passed']} pass, {s['cases_flaky']} flaky, {s['cases_failed']} fail  "
        f"mean judge score {_fmt_score(s['mean_judge_score'])}  judge errors {s['judge_errors']}",
        "By tag: " + ", ".join(f"{t} {v['passed']}/{v['trials']}" for t, v in s["by_tag"].items()),
    ]
    if s.get("trial_errors"):
        lines.append(f"Trials without a result: {s['trial_errors']} "
                     "(counted as failed, left out of latency and tokens)")
    if "judge_cache" in s:
        lines.append(judge_cache_line(s["judge_cache"]))
    if "distributed" in results:
        lines.append(distributed_line(results["distributed"]))
    return "\n".join(lines)


def judge_cache_line(c: dict[str, int]) -> str:
    line = f"Judge cache (Redis): {c['hits']} hit(s), {c['misses']} miss(es)"
    if c.get("unavailable"):
        line += f", {c['unavailable']} graded without the cache (Redis unavailable)"
    return line


def distributed_line(d: dict[str, Any]) -> str:
    workers = ", ".join(f"{w} {n}" for w, n in d["workers"].items()) or "none"
    line = (f"Transport {d['transport']}, run {d['run_id']}: {d['received']}/{d['expected']} results "
            f"(workers: {workers}), {d['duplicates_dropped']} duplicate(s) dropped, "
            f"{d['dead_lettered']} dead-lettered, {d['timed_out']} timed out")
    if d.get("rejected"):
        line += f", {d['rejected']} rejected"
    if d.get("warning"):
        line += f"\nwarning: {d['warning']}"
    return line


def markdown_summary(results: dict[str, Any], gate_markdown: str | None = None) -> str:
    s = results["summary"]
    tokens = s["tokens"]
    out = [
        f"# Eval results: {results['suite']}",
        "",
        f"Target `{results['target']}`, {results['trials']} trial(s) per case, seed {results['seed']}.  ",
        f"Agent LLM: {results['agent_llm']}.  ",
        f"Judge: {results['judge']}.",
        "",
        "| Metric | Value |",
        "|--------|-------|",
        f"| Pass rate (trials) | {s['pass_rate']:.3f} ({s['trials_passed']}/{s['trials']}) |",
        f"| Cases pass / flaky / fail | {s['cases_passed']} / {s['cases_flaky']} / {s['cases_failed']} |",
        f"| Critical cases not passing | {', '.join(s['critical_not_passing']) or 'none'} |",
        f"| Mean judge score | {_fmt_score(s['mean_judge_score'])} "
        f"({s['judge_scored']} scored, {s['judge_errors']} errors) |",
        *([f"| Trials without a result | {s['trial_errors']} |"] if s.get("trial_errors") else []),
        f"| Latency p50 / p95 | {_ms(s['latency_ms']['p50'])} / {_ms(s['latency_ms']['p95'])} |",
        f"| Tokens | {tokens['total']}{' (estimated)' if tokens['estimated'] else ''} |",
        *([f"| Judge cache | {s['judge_cache']['hits']} hit(s), {s['judge_cache']['misses']} miss(es) |"]
          if "judge_cache" in s else []),
        *([f"| Distributed | {distributed_line(results['distributed']).splitlines()[0]} |"]
          if "distributed" in results else []),
        "",
        "## By tag",
        "",
        "| Tag | Passed | Pass rate |",
        "|-----|--------|-----------|",
        *[f"| {t} | {v['passed']}/{v['trials']} | {v['pass_rate']:.3f} |" for t, v in s["by_tag"].items()],
        "",
        "## Cases",
        "",
        "| Case | Critical | Passed | Status | Judge | Failures |",
        "|------|----------|--------|--------|-------|----------|",
    ]
    for c in results["cases"]:
        fails = "<br>".join(_cell(f) for f in c["failures"][:3])
        out.append(f"| {c['id']} | {'yes' if c['critical'] else ''} | {c['passed']}/{c['trials']} | {c['status']} | "
                   f"{_fmt_score(c['mean_judge_score'])} | {fails} |")
    if gate_markdown:
        out += ["", gate_markdown]
    return "\n".join(out) + "\n"


def junit_xml(results: dict[str, Any]) -> str:
    s = results["summary"]
    failed = s["cases"] - s["cases_passed"]
    suite_el = ET.Element("testsuite", name=results["suite"], tests=str(s["cases"]), failures=str(failed),
                          errors="0", skipped="0")
    for c in results["cases"]:
        tc = ET.SubElement(suite_el, "testcase", classname=results["suite"], name=c["id"],
                           time=f"{(c['mean_latency_ms'] or 0) / 1000:.3f}")
        if c["status"] != "pass":
            fail = ET.SubElement(tc, "failure", message=f"{c['status']}: {c['passed']}/{c['trials']} trials passed",
                                 type=c["status"])
            fail.text = "\n".join(one_line(f) for f in c["failures"])
        ET.SubElement(tc, "system-out").text = (
            f"pass_rate={c['pass_rate']} critical={c['critical']} tags={','.join(c['tags'])} "
            f"judge={c['mean_judge_score']}")
    root = ET.Element("testsuites", name="evalh")
    root.append(suite_el)
    ET.indent(root)
    return '<?xml version="1.0" encoding="UTF-8"?>\n' + ET.tostring(root, encoding="unicode") + "\n"


def write_reports(results: dict[str, Any], out_dir: Path, gate_markdown: str | None = None) -> list[Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    paths = [out_dir / "results.json", out_dir / "summary.md", out_dir / "junit.xml"]
    write_json(results, paths[0])
    paths[1].write_text(markdown_summary(results, gate_markdown), encoding="utf-8")
    paths[2].write_text(junit_xml(results), encoding="utf-8")
    return paths
