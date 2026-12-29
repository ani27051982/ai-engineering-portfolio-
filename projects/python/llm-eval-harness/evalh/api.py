# Author: Animesh Kumar Dubey

"""Read-only HTTP API over the run history: suites, runs, per-case results with rule and judge details,
pass-rate trends and the regression diff between two runs. It writes nothing; runs are still made by
`evalh run` (and the Kafka workers and results sink). Started by `python -m evalh serve`.

Configuration (environment):
  EVALH_API_SOURCE        auto (default: postgres when DATABASE_URL is set, else reports), postgres or reports
  DATABASE_URL, EVALH_DB_SCHEMA   the results store (postgres source)
  EVALH_REPORTS_DIR       results.json files to read (reports source, default reports)
  EVALH_BASELINES_DIR     baseline files, for the gate of a report file (reports source, default baselines)
  EVALH_SUITES_DIR        suite YAML files listed by /suites (default suites)
  EVALH_API_TOKEN         when set, every endpoint but /livez and /health needs the header X-API-Token
  EVALH_API_REQUIRE_TOKEN true: refuse to start without EVALH_API_TOKEN (the cloud overlays set it, because
                          they publish this API)
  EVALH_API_CORS_ORIGINS  comma-separated origins allowed by CORS (default none: the UI calls it server-side)
"""

from __future__ import annotations

import hmac
import os
import sys
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Any

import psycopg
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from . import __version__, gate
from .history import RunSource, as_baseline, source_from_env
from .store.db import StoreError
from .suite import SuiteError, load_suite


# ---------- response models ----------
class GateOut(BaseModel):
    evaluated: bool
    passed: bool | None = None
    baseline_ref: str | None = None
    failures: list[str] = Field(default_factory=list)
    metrics: list[dict[str, Any]] = Field(default_factory=list)


class RunOut(BaseModel):
    run_id: str
    suite: str
    target: str
    transport: str | None = None
    agent_llm: str | None = None
    judge: str | None = None
    trials_per_case: int | None = None
    seed: int | None = None
    git_sha: str | None = None
    branch: str | None = None
    completed_at: str
    summary: dict[str, Any]
    gate: GateOut


class CaseResultOut(BaseModel):
    id: str
    tags: list[str] = Field(default_factory=list)
    critical: bool
    trials: int
    passed: int
    pass_rate: float
    status: str
    mean_judge_score: float | None = None
    judge_errors: int = 0
    failures: list[str] = Field(default_factory=list)


class RunDetailOut(RunOut):
    cases: list[CaseResultOut]


class CheckOut(BaseModel):
    type: str
    passed: bool
    reason: str | None = None


class JudgeOut(BaseModel):
    score: int | None = None
    reason: str | None = None
    error: str | None = None
    attempts: int | None = None
    cache: str | None = None


class TrialOut(BaseModel):
    trial: int
    seed: int
    passed: bool
    failures: list[str]
    checks: list[CheckOut]
    judge: JudgeOut | None = None
    trace: dict[str, Any]
    worker_id: str | None = None
    attempts: int | None = None


class CaseDetailOut(BaseModel):
    run_id: str
    suite: str
    target: str
    case: CaseResultOut
    definition: dict[str, Any] | None = None
    trials: list[TrialOut]


class LatestRunOut(BaseModel):
    target: str
    run_id: str
    completed_at: str
    pass_rate: float
    gate_passed: bool | None = None


class SuiteOut(BaseModel):
    name: str
    description: str = ""
    target: str | None = None
    trials: int | None = None
    cases: int | None = None
    critical_cases: int | None = None
    judged_cases: int | None = None
    checks: int | None = None
    file: str | None = None
    runs: int
    latest: list[LatestRunOut]


class SuiteDetailOut(SuiteOut):
    case_definitions: list[dict[str, Any]]


class TrendPointOut(BaseModel):
    run_id: str
    target: str
    completed_at: str
    pass_rate: float
    mean_judge_score: float | None = None
    trials: int | None = None
    gate_evaluated: bool
    gate_passed: bool | None = None
    git_sha: str | None = None


class TrendOut(BaseModel):
    suite: str
    points: list[TrendPointOut]


class CaseTrendOut(BaseModel):
    case_id: str
    critical: bool
    run_id: str
    target: str
    completed_at: str
    pass_rate: float
    status: str


class DiffOut(BaseModel):
    head: RunOut
    base: RunOut
    passed: bool
    failures: list[str]
    notes: list[str]
    rows: list[dict[str, Any]]
    metrics: list[dict[str, Any]]
    thresholds: dict[str, float]


class HealthOut(BaseModel):
    status: str
    source: str
    detail: str
    runs: int | None = None
    version: str


# ---------- helpers ----------
def _suite_files(suites_dir: Path) -> dict[str, tuple[Any, str]]:
    found: dict[str, tuple[Any, str]] = {}
    if suites_dir.is_dir():
        for path in sorted([*suites_dir.glob("*.yaml"), *suites_dir.glob("*.yml")]):
            try:
                suite = load_suite(path)
            except SuiteError:
                continue  # `evalh validate` reports broken suite files; the dashboard lists the good ones
            found.setdefault(suite.suite, (suite, path.name))
    return found


def _suite_out(name: str, defn: tuple[Any, str] | None, runs: list[dict[str, Any]]) -> dict[str, Any]:
    latest: dict[str, dict[str, Any]] = {}
    for r in runs:  # newest first
        if r["target"] not in latest:
            latest[r["target"]] = {"target": r["target"], "run_id": r["run_id"], "completed_at": r["completed_at"],
                                   "pass_rate": r["summary"]["pass_rate"], "gate_passed": r["gate"]["passed"]}
    out: dict[str, Any] = {"name": name, "runs": len(runs), "latest": list(latest.values())}
    if defn is not None:
        suite, file = defn
        out.update(description=suite.description, target=suite.target, trials=suite.trials, cases=len(suite.cases),
                   critical_cases=sum(c.critical for c in suite.cases),
                   judged_cases=sum(c.judge is not None for c in suite.cases),
                   checks=sum(len(c.checks) for c in suite.cases), file=file)
    return out


def _case_definition(suite: Any, case_id: str) -> dict[str, Any] | None:
    case = next((c for c in suite.cases if c.id == case_id), None)
    return None if case is None else case.model_dump(mode="json")


def _token(env: Mapping[str, str]) -> str:
    token = env.get("EVALH_API_TOKEN", "").strip()
    required = env.get("EVALH_API_REQUIRE_TOKEN", "").strip().lower()
    if required not in ("", "true", "false"):
        raise ValueError(f"EVALH_API_REQUIRE_TOKEN must be true or false, got {required!r}")
    if required == "true" and not token:
        raise ValueError("EVALH_API_REQUIRE_TOKEN is true but EVALH_API_TOKEN is not set: "
                         "the run history (prompts, answers, tool arguments) would be open to everyone")
    return token


def create_app(env: Mapping[str, str] | None = None, source: RunSource | None = None) -> FastAPI:
    env = os.environ if env is None else env
    src = source if source is not None else source_from_env(env)
    suites_dir = Path(env.get("EVALH_SUITES_DIR", "suites"))
    token = _token(env)
    run_limit = int(env.get("EVALH_API_MAX_RUNS", "500"))

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        yield
        src.close()

    app = FastAPI(lifespan=lifespan, title="llm-eval-harness read API", version=__version__,
                  description="Read-only: suites, runs, case results, trends and run diffs.")
    app.state.source = src

    origins = [o.strip() for o in env.get("EVALH_API_CORS_ORIGINS", "").split(",") if o.strip()]
    if origins:
        from fastapi.middleware.cors import CORSMiddleware

        app.add_middleware(CORSMiddleware, allow_origins=origins, allow_methods=["GET"],
                           allow_headers=["X-API-Token"])

    @app.exception_handler(StoreError)
    async def _store_error(_: Request, exc: StoreError) -> JSONResponse:
        return JSONResponse(status_code=503, content={"detail": f"run history unavailable: {exc}"})

    @app.exception_handler(psycopg.Error)
    async def _pg_error(_: Request, exc: psycopg.Error) -> JSONResponse:
        return JSONResponse(status_code=503, content={"detail": f"run history unavailable: {_no_answer(exc)}"})

    def _no_answer(exc: psycopg.Error) -> str:
        """For the caller; what psycopg says names the database host and login and goes to the log."""
        print(f"error: postgres: {type(exc).__name__}: {str(exc).strip()}", file=sys.stderr, flush=True)
        return "Postgres did not answer"

    def require_token(x_api_token: Annotated[str | None, Header()] = None) -> None:
        if token and not (x_api_token and hmac.compare_digest(x_api_token.encode(), token.encode())):
            raise HTTPException(status_code=401, detail="missing or wrong X-API-Token")

    guarded = [Depends(require_token)]

    def run_or_404(run_id: str) -> dict[str, Any]:
        run = src.get_run(run_id)
        if run is None:
            raise HTTPException(status_code=404, detail=f"no completed run {run_id!r}")
        return run

    @app.get("/livez")
    async def livez() -> dict[str, str]:  # async: answers even while every worker thread waits for the store
        return {"status": "ok"}

    @app.get("/health", response_model=HealthOut)
    def health() -> Any:
        # Open without a token (the readiness probe), so it says nothing about where the store is.
        try:
            runs = sum(src.count_runs().values())
        except (StoreError, psycopg.Error) as exc:
            detail = _no_answer(exc) if isinstance(exc, psycopg.Error) else str(exc)
            return JSONResponse(status_code=503, content={
                "status": "unavailable", "source": src.kind, "detail": detail, "runs": None,
                "version": __version__})
        return {"status": "ok", "source": src.kind, "detail": "the run history can be read", "runs": runs,
                "version": __version__}

    @app.get("/suites", response_model=list[SuiteOut], dependencies=guarded)
    def suites() -> Any:
        files, counts = _suite_files(suites_dir), src.count_runs()
        recent: dict[str, list[dict[str, Any]]] = {}
        for r in src.list_runs(limit=run_limit):
            recent.setdefault(r["suite"], []).append(r)
        for name in counts.keys() - recent.keys():  # its runs are older than the newest ones of all suites
            recent[name] = src.list_runs(suite=name, limit=run_limit)
        names = list(files) + sorted(counts.keys() - files.keys())
        return [{**_suite_out(n, files.get(n), recent.get(n, [])), "runs": counts.get(n, 0)} for n in names]

    @app.get("/suites/{name}", response_model=SuiteDetailOut, dependencies=guarded)
    def suite_detail(name: str) -> Any:
        defn = _suite_files(suites_dir).get(name)
        runs = src.list_runs(suite=name, limit=run_limit)
        if defn is None and not runs:
            raise HTTPException(status_code=404, detail=f"no suite {name!r}")
        out = _suite_out(name, defn, runs)
        out["runs"] = src.count_runs().get(name, 0)
        out["case_definitions"] = [c.model_dump(mode="json") for c in defn[0].cases] if defn else []
        return out

    @app.get("/runs", response_model=list[RunOut], dependencies=guarded)
    def runs(suite: str | None = None, target: str | None = None,
             limit: Annotated[int, Query(ge=1, le=1000)] = 100) -> Any:
        return src.list_runs(suite, target, limit)

    @app.get("/runs/{run_id}", response_model=RunDetailOut, dependencies=guarded)
    def run_detail(run_id: str) -> Any:
        return run_or_404(run_id)

    @app.get("/runs/{run_id}/cases/{case_id}", response_model=CaseDetailOut, dependencies=guarded)
    def case_detail(run_id: str, case_id: str) -> Any:
        run = run_or_404(run_id)
        case = next((c for c in run["cases"] if c["id"] == case_id), None)
        if case is None:
            raise HTTPException(status_code=404, detail=f"run {run_id!r} has no case {case_id!r}")
        defn = _suite_files(suites_dir).get(run["suite"])
        return {"run_id": run_id, "suite": run["suite"], "target": run["target"], "case": case,
                "definition": _case_definition(defn[0], case_id) if defn else None,
                "trials": src.case_trials(run_id, case_id)}

    @app.get("/trends", response_model=TrendOut, dependencies=guarded)
    def trends(suite: str, target: str | None = None,
               last: Annotated[int, Query(ge=1, le=1000)] = 50) -> Any:
        points = [{"run_id": r["run_id"], "target": r["target"], "completed_at": r["completed_at"],
                   "pass_rate": r["summary"]["pass_rate"], "mean_judge_score": r["summary"].get("mean_judge_score"),
                   "trials": r["summary"].get("trials"), "gate_evaluated": r["gate"]["evaluated"],
                   "gate_passed": r["gate"]["passed"], "git_sha": r["git_sha"]}
                  for r in src.list_runs(suite, target, last)]
        return {"suite": suite, "points": list(reversed(points))}  # oldest first

    @app.get("/trends/cases", response_model=list[CaseTrendOut], dependencies=guarded)
    def case_trends(suite: str, target: str | None = None,
                    last: Annotated[int, Query(ge=1, le=100)] = 10) -> Any:
        return src.case_history(suite, target, last)

    @app.get("/diff", response_model=DiffOut, dependencies=guarded)
    def diff(base: str, head: str,
             max_pass_rate_drop: Annotated[float, Query(ge=0, le=1)] = gate.GateThresholds.max_pass_rate_drop,
             max_judge_drop: Annotated[float, Query(ge=0, le=4)] = gate.GateThresholds.max_judge_drop) -> Any:
        base_run, head_run = run_or_404(base), run_or_404(head)
        if base_run["suite"] != head_run["suite"]:
            raise HTTPException(status_code=422, detail=f"runs are of different suites: {base_run['suite']!r} "
                                                        f"and {head_run['suite']!r}")
        thr = gate.GateThresholds(max_pass_rate_drop=max_pass_rate_drop, max_judge_drop=max_judge_drop)
        try:
            result = gate.compare(as_baseline(head_run), as_baseline(base_run), thr)
        except gate.GateInputError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from None
        return {"head": head_run, "base": base_run, "passed": result.passed, "failures": result.failures,
                "notes": result.notes, "rows": result.rows, "metrics": result.metrics,
                "thresholds": {"max_pass_rate_drop": thr.max_pass_rate_drop, "max_judge_drop": thr.max_judge_drop}}

    return app
