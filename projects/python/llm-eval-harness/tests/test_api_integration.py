# Author: Animesh Kumar Dubey

"""The read-only HTTP API over the Postgres results store. Skipped unless DATABASE_URL is set.

Two runs are stored with their gate verdicts the way `evalh run` stores them, then read back over HTTP.
"""

import json
import socket
import threading
import time
import warnings

import psycopg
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
    assert "postgresql" not in body["detail"]  # open without a token: not a word about where the store is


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


class Proxy:
    """A TCP proxy in front of Postgres that can be cut: open connections close and new ones are refused."""

    def __init__(self, host, port):
        self.upstream, self.sockets = (host, port), []
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                client, _ = self.listener.accept()
            except OSError:
                return
            server = socket.create_connection(self.upstream)
            self.sockets += [client, server]
            for a, b in ((client, server), (server, client)):
                threading.Thread(target=self._copy, args=(a, b), daemon=True).start()

    @staticmethod
    def _copy(a, b):
        try:
            while data := a.recv(65536):
                b.sendall(data)
        except OSError:
            pass

    def cut(self):
        for s in [self.listener, *self.sockets]:
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            s.close()


def test_a_database_that_goes_away_is_a_quick_503(pg_env):
    """The dashboard gives up after 10 s and the readiness probe after 5 s; before, each answer took 30 s."""
    env, _ = pg_env
    parts = psycopg.conninfo.conninfo_to_dict(DATABASE_URL)
    proxy = Proxy(parts.get("host", "localhost"), int(parts.get("port", 5432)))
    url = psycopg.conninfo.make_conninfo(DATABASE_URL, host="127.0.0.1", port=proxy.port)
    with TestClient(create_app({**env, "DATABASE_URL": url, "EVALH_API_SOURCE": "postgres"})) as c:
        assert c.get("/health").status_code == 200
        proxy.cut()
        for _ in range(3):
            started = time.monotonic()
            answer = c.get("/health")
            assert answer.status_code == 503 and time.monotonic() - started < 9
            assert str(proxy.port) not in answer.text
