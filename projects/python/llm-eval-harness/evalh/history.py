# Author: Animesh Kumar Dubey

"""Where the read-only API (`evalh serve`) reads finished runs from.

Two sources give the same shapes:
  * PostgresSource: the results store (runs, case_results, trials, judge_scores, gate_verdicts). This is the
    real history: every `evalh run` with DATABASE_URL set and every run the Kafka results sink completed.
  * ReportsSource: the results.json files under a reports directory, for a laptop without Postgres. A report
    file has no stored gate verdict, so the gate is evaluated on read against the baseline file of the same
    suite (default thresholds), the same comparison `evalh compare` makes.

Shapes (plain dicts, validated by the API's response models):
  run:    run_id, suite, target, transport, agent_llm, judge, trials_per_case, seed, git_sha, branch,
          completed_at, summary {...results.json summary..., trial_errors}, gate {evaluated, passed,
          baseline_ref, failures, metrics}; get_run adds cases [{id, tags, critical, trials, passed, pass_rate,
          status, mean_judge_score, judge_errors, failures}]
  trial:  trial, seed, passed, failures, checks, judge {score, reason, error, attempts, cache} | None, trace
"""

from __future__ import annotations

import json
import sys
import threading
import time
from collections import Counter
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any, Protocol

from . import gate
from .report import trial_errors
from .store.db import DbSettings, StoreError
from .store.results_store import ResultsStore

API_WAIT_S = 3.0  # below the dashboard's 10 s and the readiness probe's 5 s


class RunSource(Protocol):
    kind: str

    def describe(self) -> str: ...

    def list_runs(self, suite: str | None = None, target: str | None = None,
                  limit: int = 200) -> list[dict[str, Any]]: ...

    def get_run(self, run_id: str) -> dict[str, Any] | None: ...

    def case_trials(self, run_id: str, case_id: str) -> list[dict[str, Any]]: ...

    def case_history(self, suite: str, target: str | None = None, last: int = 10) -> list[dict[str, Any]]: ...

    def count_runs(self) -> dict[str, int]: ...

    def close(self) -> None: ...


class PostgresSource:
    """The results store. The pool is opened on first use and again after a failed open, so the API starts
    (and reports itself unhealthy) while Postgres is down, and recovers without a restart.

    Nobody waits long for a database that is away: an answer after 3 s is a 503 the dashboard can show, one
    after 30 s is a dashboard that gave up. After a failed open the next try is 2 s later, so requests that
    arrive together do not queue up to fail one after the other."""

    kind = "postgres"
    retry_after_s = 2.0

    def __init__(self, settings: DbSettings):
        self.settings = replace(settings, connect_timeout_s=min(settings.connect_timeout_s, API_WAIT_S),
                                pool_timeout_s=min(settings.pool_timeout_s, API_WAIT_S),
                                tcp_user_timeout_ms=int(API_WAIT_S * 1000), statement_timeout_ms=8000)
        self._store: ResultsStore | None = None
        self._lock = threading.Lock()
        self._failed_at = float("-inf")

    def describe(self) -> str:
        return f"Postgres {self.settings.describe()}"

    def store(self) -> ResultsStore:
        with self._lock:
            if self._store is None:
                if time.monotonic() - self._failed_at < self.retry_after_s:
                    raise StoreError("Postgres is not reachable")
                try:
                    self._store = ResultsStore.open(self.settings)
                except StoreError as exc:  # names the host and the login: for the log, not for a caller
                    self._failed_at = time.monotonic()
                    print(f"error: postgres: {exc}", file=sys.stderr, flush=True)
                    raise StoreError("Postgres is not reachable") from exc
            return self._store

    def list_runs(self, suite: str | None = None, target: str | None = None,
                  limit: int = 200) -> list[dict[str, Any]]:
        return self.store().list_runs(suite, target, limit)

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        return self.store().get_run(run_id)

    def case_trials(self, run_id: str, case_id: str) -> list[dict[str, Any]]:
        return self.store().case_trials(run_id, case_id)

    def case_history(self, suite: str, target: str | None = None, last: int = 10) -> list[dict[str, Any]]:
        return self.store().case_history(suite, target, last)

    def count_runs(self) -> dict[str, int]:
        return self.store().count_runs()

    def close(self) -> None:
        with self._lock:
            if self._store is not None:
                self._store.close()
                self._store = None


class ReportsSource:
    """results.json files under a directory (any depth). A run's id is its distributed run id when it has one,
    otherwise its directory relative to the reports directory with '/' replaced by '.' ('demo', 'ci.nightly')."""

    kind = "reports"

    def __init__(self, reports_dir: Path, baselines_dir: Path | None = None):
        self.reports_dir, self.baselines_dir = reports_dir, baselines_dir

    def describe(self) -> str:
        return f"results.json files under {self.reports_dir}"

    def _baselines(self) -> list[tuple[dict[str, Any], str]]:
        found: list[tuple[dict[str, Any], str]] = []
        if self.baselines_dir and self.baselines_dir.is_dir():
            for path in sorted(self.baselines_dir.glob("*.json")):
                try:
                    data = json.loads(path.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    continue
                if isinstance(data, dict) and "suite" in data:
                    found.append((data, f"baseline file {path.name}"))
        return found

    def _load(self) -> list[dict[str, Any]]:
        if not self.reports_dir.is_dir():
            raise StoreError(f"reports directory {self.reports_dir} does not exist: run `make eval` first")
        baselines = self._baselines()
        runs = []
        for path in sorted(self.reports_dir.rglob("results.json")):
            try:
                results = json.loads(path.read_text(encoding="utf-8"))
                gate.check_run(results, str(path))
            except (OSError, ValueError):
                continue  # a report being written or a stray file: skip it, as a directory listing would
            rel = path.parent.relative_to(self.reports_dir).as_posix()
            run_id = (results.get("distributed") or {}).get("run_id") or (rel.replace("/", ".") or "root")
            try:
                runs.append(_run_from_results(results, run_id, _baseline_for(results, baselines)))
            except (KeyError, TypeError):  # JSON of another kind that happens to have cases
                continue
        runs.sort(key=lambda r: (r["run"]["completed_at"], r["run"]["run_id"]), reverse=True)
        return runs

    def list_runs(self, suite: str | None = None, target: str | None = None,
                  limit: int = 200) -> list[dict[str, Any]]:
        runs = [r["run"] for r in self._load()
                if (suite is None or r["run"]["suite"] == suite) and (target is None or r["run"]["target"] == target)]
        return runs[:max(1, limit)]

    def _find(self, run_id: str) -> dict[str, Any] | None:
        return next((r for r in self._load() if r["run"]["run_id"] == run_id), None)

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        found = self._find(run_id)
        if found is None:
            return None
        cases = [{k: c.get(k) for k in ("id", "tags", "critical", "trials", "passed", "pass_rate", "status",
                                        "mean_judge_score", "judge_errors", "failures")}
                 for c in found["results"]["cases"]]
        return dict(found["run"], cases=cases)

    def case_trials(self, run_id: str, case_id: str) -> list[dict[str, Any]]:
        found = self._find(run_id)
        case = next((c for c in found["results"]["cases"] if c["id"] == case_id), None) if found else None
        return [] if case is None else [
            {"trial": t["trial"], "seed": t["seed"], "passed": t["passed"], "failures": t["failures"],
             "checks": t["checks"], "trace": t["trace"], "worker_id": None, "attempts": None,
             "judge": t.get("judge")} for t in case["trial_results"]]

    def case_history(self, suite: str, target: str | None = None, last: int = 10) -> list[dict[str, Any]]:
        recent = [r for r in self._load()
                  if r["run"]["suite"] == suite and (target is None or r["run"]["target"] == target)][:max(1, last)]
        rows = []
        for r in reversed(recent):  # oldest first
            for position, c in enumerate(r["results"]["cases"]):
                rows.append({"case_id": c["id"], "critical": c["critical"], "position": position,
                             "run_id": r["run"]["run_id"], "target": r["run"]["target"],
                             "completed_at": r["run"]["completed_at"], "pass_rate": c["pass_rate"],
                             "status": c["status"]})
        rows.sort(key=lambda x: (x["position"], x["case_id"]))  # stable: runs stay oldest first per case
        return rows

    def count_runs(self) -> dict[str, int]:
        return dict(sorted(Counter(r["run"]["suite"] for r in self._load()).items()))

    def close(self) -> None:
        pass


def _baseline_for(results: dict[str, Any],
                  baselines: list[tuple[dict[str, Any], str]]) -> tuple[dict[str, Any], str] | None:
    """The suite's baseline recorded with the same target, judge and agent model, as far as there is one."""
    def fit(baseline: dict[str, Any]) -> tuple[bool, ...]:
        return tuple(baseline.get(k) == results.get(k) for k in ("target", "judge", "agent_llm"))

    of_suite = [b for b in baselines if b[0]["suite"] == results["suite"]]
    return max(of_suite, key=lambda b: fit(b[0]), default=None)  # the first file of equals


def _run_from_results(results: dict[str, Any], run_id: str,
                      baseline: tuple[dict[str, Any], str] | None) -> dict[str, Any]:
    summary = dict(results["summary"], trial_errors=trial_errors(results))
    gate_info: dict[str, Any] = {"evaluated": False, "passed": None, "baseline_ref": None, "failures": [],
                                 "metrics": []}
    if baseline is not None:
        try:
            verdict = gate.compare(results, baseline[0], gate.GateThresholds())
        except gate.GateInputError as exc:
            verdict = gate.GateResult(False, [str(exc)])
        gate_info = {"evaluated": True, "passed": verdict.passed, "baseline_ref": baseline[1],
                     "failures": verdict.failures, "metrics": verdict.metrics}
    run = {"run_id": run_id, "suite": results["suite"], "target": results["target"],
           "transport": (results.get("distributed") or {}).get("transport", "local"),
           "agent_llm": results.get("agent_llm"),
           "judge": results["judge"], "trials_per_case": results["trials"], "seed": results["seed"],
           "git_sha": None, "branch": None, "completed_at": results.get("created_at", ""), "summary": summary,
           "gate": gate_info}
    return {"run": run, "results": results}


def as_baseline(run: dict[str, Any]) -> dict[str, Any]:
    """A run with its cases (get_run) in the shape gate.compare reads."""
    return {"suite": run["suite"], "target": run["target"], "agent_llm": run["agent_llm"], "judge": run["judge"],
            "trials": run["trials_per_case"], "summary": run["summary"], "cases": run["cases"]}


def source_from_env(env: Mapping[str, str]) -> RunSource:
    """EVALH_API_SOURCE: postgres, reports or auto (postgres when DATABASE_URL is set, default)."""
    kind = env.get("EVALH_API_SOURCE", "auto").strip().lower() or "auto"
    if kind not in ("auto", "postgres", "reports"):
        raise ValueError(f"EVALH_API_SOURCE must be auto, postgres or reports, got {kind!r}")
    settings = DbSettings.from_env(env)
    if kind == "postgres" or (kind == "auto" and settings is not None):
        if settings is None:
            raise ValueError("EVALH_API_SOURCE=postgres needs DATABASE_URL")
        return PostgresSource(settings)
    return ReportsSource(Path(env.get("EVALH_REPORTS_DIR", "reports")),
                         Path(env.get("EVALH_BASELINES_DIR", "baselines")))
