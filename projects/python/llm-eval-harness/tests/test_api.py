# Author: Animesh Kumar Dubey

"""The read-only HTTP API (`evalh serve`) over results.json files: no database, no network.

The runs are real: the demo and the degraded demo agent are run through the CLI into a temporary reports
directory, so the API reads exactly what `make eval` and `make eval-regressed` write.
"""

import json
import shutil
import warnings

import pytest

from evalh.api import create_app
from evalh.cli import build_parser, main
from evalh.history import PostgresSource, ReportsSource, source_from_env
from evalh.store.db import DbSettings
from tests.conftest import BASELINE_PATH, ROOT, SUITE_PATH

with warnings.catch_warnings():
    warnings.simplefilter("ignore")  # starlette's notice about its httpx-based test client
    from fastapi.testclient import TestClient

STUB = {"LLM_PROVIDER": "stub"}


@pytest.fixture(scope="module")
def reports(tmp_path_factory):
    root = tmp_path_factory.mktemp("reports")
    assert main(["run", str(SUITE_PATH), "--target", "demo", "--out", str(root / "demo")], STUB) == 0
    assert main(["run", str(SUITE_PATH), "--target", "demo-regressed", "--out",
                 str(root / "nightly" / "regressed")], STUB) == 0
    # the regressed run is the newer one, whatever the clock resolution
    path = root / "nightly" / "regressed" / "results.json"
    data = json.loads(path.read_text())
    data["created_at"] = "2999-01-01T00:00:00+00:00"
    path.write_text(json.dumps(data))
    (root / "broken").mkdir()
    (root / "broken" / "results.json").write_text("{not json")
    return root


def env_for(reports_dir, **extra):
    return {"EVALH_API_SOURCE": "reports", "EVALH_REPORTS_DIR": str(reports_dir),
            "EVALH_BASELINES_DIR": str(BASELINE_PATH.parent), "EVALH_SUITES_DIR": str(ROOT / "suites"), **extra}


@pytest.fixture(scope="module")
def client(reports):
    with TestClient(create_app(env_for(reports))) as c:
        yield c


def test_livez_and_health(client):
    assert client.get("/livez").json() == {"status": "ok"}
    body = client.get("/health").json()
    assert body["status"] == "ok" and body["source"] == "reports" and body["runs"] == 2


def test_runs_newest_first_with_gate_from_the_baseline_file(client):
    runs = client.get("/runs").json()
    assert [r["run_id"] for r in runs] == ["nightly.regressed", "demo"]
    regressed, demo = runs
    assert demo["summary"]["pass_rate"] == 1.0 and demo["gate"]["evaluated"] and demo["gate"]["passed"]
    assert regressed["gate"]["passed"] is False
    assert any("critical case status-shipped" in f for f in regressed["gate"]["failures"])
    assert regressed["gate"]["baseline_ref"] == f"baseline file {BASELINE_PATH.name}"
    assert {m["metric"] for m in regressed["gate"]["metrics"]} >= {"pass rate", "critical cases passing"}


def test_runs_filters_and_limit(client):
    assert [r["run_id"] for r in client.get("/runs", params={"target": "demo"}).json()] == ["demo"]
    assert client.get("/runs", params={"suite": "other"}).json() == []
    assert len(client.get("/runs", params={"limit": 1}).json()) == 1
    assert client.get("/runs", params={"limit": 0}).status_code == 422


def test_run_detail_lists_cases_in_suite_order(client):
    run = client.get("/runs/demo").json()
    assert len(run["cases"]) == 18 and run["cases"][0]["id"] == "status-shipped"
    assert all(c["status"] == "pass" for c in run["cases"])
    assert client.get("/runs/nope").status_code == 404


def test_case_detail_has_rule_checks_judge_trace_and_definition(client):
    body = client.get("/runs/nightly.regressed/cases/status-shipped").json()
    assert body["case"]["status"] == "fail" and body["case"]["critical"] is True
    assert body["definition"]["checks"][0] == {"type": "tool_called", "tool": "lookup_order",
                                               "args": {"order_id": "QM-1001"}}
    assert len(body["trials"]) == 3
    trial = body["trials"][0]
    assert {c["type"] for c in trial["checks"]} == {"tool_called", "contains", "not_contains"}
    assert any(not c["passed"] for c in trial["checks"])
    assert trial["judge"]["score"] is not None and trial["judge"]["reason"]
    assert "chargeback" in trial["trace"]["output"].lower()
    assert client.get("/runs/demo/cases/nope").status_code == 404


def test_suites_list_and_detail(client):
    (suite,) = client.get("/suites").json()
    assert suite["name"] == "support-agent" and suite["file"] == "support_agent.yaml"
    assert (suite["cases"], suite["critical_cases"], suite["runs"]) == (18, 7, 2)
    assert {(x["target"], x["gate_passed"]) for x in suite["latest"]} == {("demo", True), ("demo-regressed", False)}
    detail = client.get("/suites/support-agent").json()
    assert len(detail["case_definitions"]) == 18
    assert client.get("/suites/nope").status_code == 404


def test_trend_oldest_first_and_per_target(client):
    points = client.get("/trends", params={"suite": "support-agent"}).json()["points"]
    assert [p["run_id"] for p in points] == ["demo", "nightly.regressed"]
    assert points[0]["pass_rate"] > points[1]["pass_rate"]
    only = client.get("/trends", params={"suite": "support-agent", "target": "demo"}).json()["points"]
    assert [p["target"] for p in only] == ["demo"]
    assert client.get("/trends").status_code == 422  # suite is required


def test_case_trend_has_one_row_per_case_and_run(client):
    rows = client.get("/trends/cases", params={"suite": "support-agent"}).json()
    assert len(rows) == 36
    shipped = [r for r in rows if r["case_id"] == "status-shipped"]
    assert [(r["run_id"], r["pass_rate"]) for r in shipped] == [("demo", 1.0), ("nightly.regressed", 0.0)]
    last = client.get("/trends/cases", params={"suite": "support-agent", "last": 1}).json()
    assert {r["run_id"] for r in last} == {"nightly.regressed"}


def test_diff_flags_the_regression_and_passes_a_run_against_itself(client):
    body = client.get("/diff", params={"base": "demo", "head": "nightly.regressed"}).json()
    assert body["passed"] is False and body["thresholds"] == {"max_pass_rate_drop": 0.05, "max_judge_drop": 0.25}
    verdicts = {r["id"]: r["verdict"] for r in body["rows"]}
    assert verdicts["status-shipped"] == "REGRESSED (critical)"
    same = client.get("/diff", params={"base": "demo", "head": "demo"}).json()
    assert same["passed"] and same["failures"] == []
    reverse = client.get("/diff", params={"base": "nightly.regressed", "head": "demo"}).json()
    assert reverse["passed"] and "improved" in {r["verdict"] for r in reverse["rows"]}
    assert client.get("/diff", params={"base": "demo", "head": "nope"}).status_code == 404


def test_diff_thresholds_are_parameters(client):
    loose = client.get("/diff", params={"base": "demo", "head": "nightly.regressed",
                                        "max_pass_rate_drop": 1, "max_judge_drop": 4}).json()
    assert not any("pass rate dropped" in f for f in loose["failures"])
    assert any("critical case" in f for f in loose["failures"])  # critical regressions fail whatever the limits


def test_diff_refuses_runs_of_different_suites(reports, tmp_path):
    root = tmp_path / "r"
    shutil.copytree(reports / "demo", root / "a")
    shutil.copytree(reports / "demo", root / "b")
    data = json.loads((root / "b" / "results.json").read_text())
    data["suite"] = "another-suite"
    (root / "b" / "results.json").write_text(json.dumps(data))
    with TestClient(create_app(env_for(root))) as c:
        assert c.get("/diff", params={"base": "a", "head": "b"}).status_code == 422
        names = [s["name"] for s in c.get("/suites").json()]
        assert names == ["support-agent", "another-suite"]  # a suite known only from its runs is listed too
        other = c.get("/suites/another-suite").json()
        assert other["file"] is None and other["case_definitions"] == [] and other["runs"] == 1


def test_token_guards_everything_but_liveness_and_health(reports):
    with TestClient(create_app(env_for(reports, EVALH_API_TOKEN="s3cret-test-token"))) as c:
        assert c.get("/runs").status_code == 401
        assert c.get("/runs", headers={"X-API-Token": "wrong"}).status_code == 401
        assert c.get("/runs", headers={"X-API-Token": "s3cret-test-token"}).status_code == 200
        assert c.get("/health").status_code == 200 and c.get("/livez").status_code == 200


def test_cors_is_off_unless_configured(reports):
    headers = {"Origin": "http://ui.example"}
    with TestClient(create_app(env_for(reports))) as c:
        assert "access-control-allow-origin" not in c.get("/runs", headers=headers).headers
    with TestClient(create_app(env_for(reports, EVALH_API_CORS_ORIGINS="http://ui.example"))) as c:
        assert c.get("/runs", headers=headers).headers["access-control-allow-origin"] == "http://ui.example"


def test_missing_reports_directory_is_503_not_500(tmp_path):
    with TestClient(create_app(env_for(tmp_path / "missing"))) as c:
        health = c.get("/health")
        assert health.status_code == 503 and health.json()["status"] == "unavailable"
        assert c.get("/runs").status_code == 503
        assert "make eval" in c.get("/runs").json()["detail"]


def test_unreachable_postgres_is_503_and_the_api_still_starts():
    src = PostgresSource(DbSettings(url="postgresql://u:p@127.0.0.1:1/none", connect_timeout_s=1))
    with TestClient(create_app({"EVALH_SUITES_DIR": str(ROOT / "suites")}, source=src)) as c:
        health = c.get("/health")
        assert health.status_code == 503 and health.json()["source"] == "postgres"
        assert c.get("/runs").status_code == 503
        assert c.get("/livez").status_code == 200


def test_source_selection_from_environment(tmp_path):
    assert isinstance(source_from_env({}), ReportsSource)
    assert isinstance(source_from_env({"DATABASE_URL": "postgresql://u@h/db"}), PostgresSource)
    assert isinstance(source_from_env({"DATABASE_URL": "postgresql://u@h/db", "EVALH_API_SOURCE": "reports"}),
                      ReportsSource)
    with pytest.raises(ValueError, match="needs DATABASE_URL"):
        source_from_env({"EVALH_API_SOURCE": "postgres"})
    with pytest.raises(ValueError, match="auto, postgres or reports"):
        source_from_env({"EVALH_API_SOURCE": "kafka"})


def test_serve_command_is_wired():
    args = build_parser().parse_args(["serve", "--host", "0.0.0.0", "--port", "9000"])
    assert (args.command, args.host, args.port) == ("serve", "0.0.0.0", 9000)
