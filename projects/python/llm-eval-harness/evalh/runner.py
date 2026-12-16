"""Runs every case of a suite against a target for N trials, with a concurrency limit."""

from __future__ import annotations

import hashlib
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from .checks import run_check
from .judge import LLMJudge, StandInJudge
from .report import aggregate
from .suite import Case, Suite
from .targets import Target
from .trace import Trace


def trial_seed(base_seed: int, case_id: str, trial: int) -> int:
    """Stable per-trial seed, independent of scheduling order."""
    return int(hashlib.sha256(f"{base_seed}:{case_id}:{trial}".encode()).hexdigest()[:8], 16)


def run_trial(case: Case, trial: int, seed: int, target: Target,
              judge: LLMJudge | StandInJudge) -> dict[str, Any]:
    try:
        trace = target.run(case.input, seed, case_id=case.id)
    except Exception as exc:  # a crashing target fails the trial, not the run
        trace = Trace(error=f"{type(exc).__name__}: {exc}")
    failures: list[str] = []
    checks: list[dict[str, Any]] = []
    verdict = None
    if trace.error:
        failures.append(f"target error: {trace.error}")
    else:
        for check in case.checks:
            res = run_check(check, trace)
            checks.append(vars(res))
            if not res.passed:
                failures.append(f"{res.type}: {res.reason}")
        if case.judge is not None:
            verdict = judge.grade(case.judge, case.input.message, trace.output)
            if verdict.score is not None and verdict.score < case.judge.min_score:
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


def run_suite(suite: Suite, target: Target, judge: LLMJudge | StandInJudge, *, trials: int | None = None,
              concurrency: int = 4, seed: int = 7, agent_llm: str = "") -> dict[str, Any]:
    n = trials or suite.trials
    jobs = [(case, t, trial_seed(seed, case.id, t)) for case in suite.cases for t in range(1, n + 1)]
    with ThreadPoolExecutor(max_workers=max(1, concurrency)) as pool:
        outcomes = list(pool.map(lambda j: run_trial(j[0], j[1], j[2], target, judge), jobs))
    per_case: dict[str, list[dict[str, Any]]] = {c.id: [] for c in suite.cases}
    for (case, _, _), outcome in zip(jobs, outcomes):
        per_case[case.id].append(outcome)
    meta = {
        "suite": suite.suite,
        "description": suite.description,
        "target": target.name,
        "agent_llm": agent_llm,
        "judge": judge.label,
        "trials": n,
        "seed": seed,
        "concurrency": concurrency,
    }
    return aggregate(meta, suite.cases, per_case)
