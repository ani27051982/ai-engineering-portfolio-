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


def execute_target(case: Case, seed: int, target: Target) -> Trace:
    """Run the agent once. A crashing target becomes a Trace with an error, never an exception."""
    try:
        return target.run(case.input, seed, case_id=case.id)
    except Exception as exc:  # a crashing target fails the trial, not the run
        return Trace(error=f"{type(exc).__name__}: {exc}")


def score_trial(case: Case, trial: int, seed: int, trace: Trace,
                judge: LLMJudge | StandInJudge) -> dict[str, Any]:
    """Rule checks and judge for one trace. Shared by the in-process runner and the Kafka workers."""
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


def run_trial(case: Case, trial: int, seed: int, target: Target,
              judge: LLMJudge | StandInJudge) -> dict[str, Any]:
    return score_trial(case, trial, seed, execute_target(case, seed, target), judge)


def plan_jobs(suite: Suite, trials: int | None, seed: int) -> list[tuple[Case, int, int]]:
    """Every (case, trial number, trial seed) of a run, in suite order."""
    n = trials or suite.trials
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


def run_suite(suite: Suite, target: Target, judge: LLMJudge | StandInJudge, *, trials: int | None = None,
              concurrency: int = 4, seed: int = 7, agent_llm: str = "") -> dict[str, Any]:
    jobs = plan_jobs(suite, trials, seed)
    with ThreadPoolExecutor(max_workers=max(1, concurrency)) as pool:
        outcomes = list(pool.map(lambda j: run_trial(j[0], j[1], j[2], target, judge), jobs))
    per_case: dict[str, list[dict[str, Any]]] = {c.id: [] for c in suite.cases}
    for (case, _, _), outcome in zip(jobs, outcomes):
        per_case[case.id].append(outcome)
    meta = run_meta(suite, target.name, agent_llm, judge.label, trials or suite.trials, seed, concurrency)
    return aggregate(meta, suite.cases, per_case)
