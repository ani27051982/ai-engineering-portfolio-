# Author: Animesh Kumar Dubey

"""Runs every case of a suite against a target for N trials, with a concurrency limit."""

from __future__ import annotations

import hashlib
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from .checks import CheckResult, run_check
from .judge import Judge, JudgeResult
from .report import aggregate
from .suite import Case, Suite
from .targets import Target
from .trace import ToolCall, Trace, storable


def trial_seed(base_seed: int, case_id: str, trial: int) -> int:
    """Stable per-trial seed, independent of scheduling order."""
    return int(hashlib.sha256(f"{base_seed}:{case_id}:{trial}".encode()).hexdigest()[:8], 16)


def execute_target(case: Case, seed: int, target: Target) -> Trace:
    """Run the agent once. A crashing target becomes a Trace with an error, never an exception."""
    try:
        return _clean(target.run(case.input, seed, case_id=case.id))
    except Exception as exc:  # a crashing target fails the trial, not the run
        return Trace(error=storable(f"{type(exc).__name__}: {exc}"))


def _clean(trace: Trace) -> Trace:
    trace.output, trace.error = storable(trace.output), storable(trace.error)
    trace.messages = storable(trace.messages)
    trace.tool_calls = [ToolCall(storable(c.name), storable(c.args), storable(c.result), storable(c.error))
                        for c in trace.tool_calls]
    return trace


def _run_check(check: Any, trace: Trace) -> tuple[CheckResult, str | None]:
    """A check that crashes measured nothing: its failure starts with 'error: ', which the gate never lets pass."""
    try:
        res = run_check(check, trace)
    except Exception as exc:
        reason = storable(f"could not be evaluated: {type(exc).__name__}: {exc}")
        return CheckResult(check.type, False, reason), f"error: {check.type} check {reason}"
    return res, None if res.passed else f"{res.type}: {res.reason}"


def _grade(case: Case, trace: Trace, judge: Judge) -> JudgeResult:
    """The judge's verdict. Whatever goes wrong, the result is a score or an error, never neither."""
    assert case.judge is not None
    try:
        verdict = judge.grade(case.judge, case.input.message, trace.output)
    except Exception as exc:
        return JudgeResult(None, "", storable(f"judge_error: {type(exc).__name__}: {exc}"))
    verdict.reason, verdict.error = storable(verdict.reason), storable(verdict.error)
    if verdict.score is None and not verdict.error:
        verdict.error = "judge_error: the judge returned no score"
    return verdict


def score_trial(case: Case, trial: int, seed: int, trace: Trace,
                judge: Judge) -> dict[str, Any]:
    """Rule checks and judge for one trace. Shared by the in-process runner and the Kafka workers."""
    failures: list[str] = []
    checks: list[dict[str, Any]] = []
    verdict = None
    if trace.error:
        failures.append(f"target error: {trace.error}")
    else:
        for check in case.checks:
            res, failure = _run_check(check, trace)
            checks.append(vars(res))
            if failure:
                failures.append(failure)
        if case.judge is not None:
            verdict = _grade(case, trace, judge)
            if verdict.score is None:  # not graded is not passed
                failures.append(str(verdict.error))
            elif verdict.score < case.judge.min_score:
                failures.append(f"judge: score {verdict.score} below {case.judge.min_score} ({verdict.reason})")
    return {
        "trial": trial,
        "seed": seed,
        "passed": not failures,
        "failures": failures,
        "checks": checks,
        "judge": verdict.to_dict() if verdict else None,
        "trace": trace.to_dict(),
    }


def run_trial(case: Case, trial: int, seed: int, target: Target,
              judge: Judge) -> dict[str, Any]:
    return score_trial(case, trial, seed, execute_target(case, seed, target), judge)


def plan_jobs(suite: Suite, trials: int | None, seed: int) -> list[tuple[Case, int, int]]:
    """Every (case, trial number, trial seed) of a run, in suite order."""
    n = suite.trials if trials is None else trials
    if n < 1:
        raise ValueError(f"trials must be at least 1, got {n}")
    return [(case, t, trial_seed(seed, case.id, t)) for case in suite.cases for t in range(1, n + 1)]


def run_meta(suite: Suite, target_name: str, agent_llm: str, judge_label: str, trials: int, seed: int,
             concurrency: int) -> dict[str, Any]:
    return {
        "suite": suite.suite,
        "description": suite.description,
        "target": target_name,
        "agent_llm": agent_llm,
        "judge": judge_label,
        "trials": trials,
        "seed": seed,
        "concurrency": concurrency,
    }


def run_suite(suite: Suite, target: Target, judge: Judge, *, trials: int | None = None,
              concurrency: int = 4, seed: int = 7, agent_llm: str = "") -> dict[str, Any]:
    jobs = plan_jobs(suite, trials, seed)
    with ThreadPoolExecutor(max_workers=max(1, concurrency)) as pool:
        outcomes = list(pool.map(lambda j: run_trial(j[0], j[1], j[2], target, judge), jobs))
    per_case: dict[str, list[dict[str, Any]]] = {c.id: [] for c in suite.cases}
    for (case, _, _), outcome in zip(jobs, outcomes):
        per_case[case.id].append(outcome)
    meta = run_meta(suite, target.name, agent_llm, judge.label, trials or suite.trials, seed, concurrency)
    return aggregate(meta, suite.cases, per_case)
