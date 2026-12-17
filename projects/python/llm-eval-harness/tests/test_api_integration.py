# Author: Animesh Kumar Dubey

"""The read-only HTTP API over the Postgres results store. Skipped unless DATABASE_URL is set.

Two runs are stored with their gate verdicts the way `evalh run` stores them, then read back over HTTP.
"""

import json
import warnings

import pytest

from evalh.api import create_app
from evalh.gate import GateThresholds, compare
from evalh.judge import StandInJudge
from evalh.report import to_baseline
from evalh.runner import run_suite
from evalh.wiring import build_target
from tests.conftest import BASELINE_PATH, DATABASE_URL, ROOT

with warnings.catch_warnings():
    warnings.simplefilter("ignore")
    from fastapi.testclient import TestClient

pytestmark = [
    pytest.mark.postgres,
    pytest.mark.skipif(not DATABASE_URL, reason="needs PostgreSQL: set DATABASE_URL"),
]

STUB = {"LLM_PROVIDER": "stub"}
BASELINE = json.loads(BASELINE_PATH.read_text())


@pytest.fixture(scope="module")
def client(pg_env, demo_suite):
    env, store = pg_env
    for run_id, target in (("api-good", "demo"), ("api-bad", "demo-regressed")):
        agent, label = build_target(target, STUB)
        results = run_suite(demo_suite, agent, StandInJudge(), seed=7, agent_llm=label)
        verdict = compare(to_baseline(results), BASELINE, GateThresholds())
        store.save_run(results, run_id=run_id, transport="local", git_sha="0123456789abcdef", branch="main",
                       gate_passed=verdict.passed, gate_failures=verdict.failures, gate_metrics=verdict.metrics,
                       baseline_ref="baselines/support_agent.json")
    api_env = dict(env, EVALH_API_SOURCE="postgres", EVALH_SUITES_DIR=str(ROOT / "suites"))
    with TestClient(create_app(api_env)) as c:
        yield c


def test_health_reports_the_store(client):
    body = client.get("/health").json()
    assert body["status"] == "ok" and body["source"] == "postgres" and body["runs"] == 2
    assert "***" in body["detail"]  # the password is masked


def test_runs_carry_the_stored_gate_verdict(client):
    runs = {r["run_id"]: r for r in client.get("/runs").json()}
    assert set(runs) == {"api-good", "api-bad"}
    assert runs["api-good"]["gate"] == {**runs["api-good"]["gate"], "evaluated": True, "passed": True}
    bad = runs["api-bad"]
    assert bad["gate"]["passed"] is False and bad["gate"]["baseline_ref"] == "baselines/support_agent.json"
    assert bad["summary"]["cases_failed"] > 0 and bad["git_sha"] == "0123456789abcdef"
    assert [r["run_id"] for r in client.get("/runs", params={"target": "demo"}).json()] == ["api-good"]


def test_run_and_case_detail_from_the_store(client):
    run = client.get("/runs/api-bad").json()
    assert len(run["cases"]) == 18 and run["cases"][0]["id"] == "status-shipped"
    body = client.get("/runs/api-bad/cases/status-shipped").json()
    assert len(body["trials"]) == 3 and body["definition"]["critical"] is True
    trial = body["trials"][0]
    assert trial["judge"]["score"] is not None and trial["checks"] and trial["trace"]["output"]
    assert client.get("/runs/missing").status_code == 404


def test_trends_and_diff_from_the_store(client):
    points = client.get("/trends", params={"suite": "support-agent"}).json()["points"]
    assert [p["run_id"] for p in points] == ["api-good", "api-bad"]  # oldest first
    rows = client.get("/trends/cases", params={"suite": "support-agent"}).json()
    assert len(rows) == 36
    diff = client.get("/diff", params={"base": "api-good", "head": "api-bad"}).json()
    assert diff["passed"] is False
    assert any(r["verdict"] == "REGRESSED (critical)" for r in diff["rows"])
    suites = client.get("/suites").json()
    assert suites[0]["runs"] == 2 and len(suites[0]["latest"]) == 2
