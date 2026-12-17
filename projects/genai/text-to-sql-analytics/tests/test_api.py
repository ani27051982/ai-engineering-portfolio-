# Tests for the FastAPI app: health, ask, schema, feedback, history, API keys,
# rate limit and evaluation.
#
# Author: Animesh Kumar Dubey

import json

import pytest
from fastapi.testclient import TestClient

from sqlagent.api import create_app

from .conftest import API_KEY, WEST_KEY


@pytest.fixture
def client(make_runtime):
    return TestClient(create_app(make_runtime()))


@pytest.fixture
def auth_client(make_runtime):
    return TestClient(create_app(make_runtime(api_keys={API_KEY: None, WEST_KEY: "West"})))


def test_health_ready_and_metrics(client):
    assert client.get("/healthz").json() == {"status": "ok"}
    ready = client.get("/readyz")
    body = ready.json()
    assert ready.status_code == 200 and body["ready"] and body["is_stand_in"]
    assert body["generator"] == "stand-in-rules" and body["events"] == "direct"
    client.post("/ask", json={"question": "How many stores are there?"})
    text = client.get("/metrics").text
    assert "sql_questions_total" in text and "sql_schema_docs" in text


def test_ask_and_prefix(client):
    r = client.post(
        "/api/ask", json={"question": "Net revenue by store region in 2025"}, headers={"X-User-Id": "alice"}
    )
    body = r.json()
    assert r.status_code == 200 and body["status"] == "answered" and body["row_count"] == 4
    assert body["chart"]["kind"] == "bar" and body["is_stand_in"]
    assert int(r.headers["X-RateLimit-Remaining"]) >= 0


def test_ask_validation(client):
    assert client.post("/ask", json={"question": "x"}).status_code == 422
    assert (
        client.post("/ask", json={"question": "valid question"}, headers={"X-User-Id": "bad user!"}).status_code == 400
    )
    assert client.post("/ask", json={"question": "valid question"}, headers={"X-Tenant": "Mars"}).status_code == 400


def test_schema_endpoint(client):
    body = client.get("/schema").json()
    assert "orders" in {t["name"] for t in body["tables"]}
    assert "net_revenue" in {m["name"] for m in body["metrics"]}
    assert body["warehouse"]["row_counts"]["calendar"] == 731
    assert body["values"]["stores.store_region"] == ["East", "North", "South", "West"]
    assert len(body["examples"]) >= 60 and body["index"]["table"] == 8


def test_feedback_review_and_reuse(client):
    app_rt = client.app.state.runtime
    headers = {"X-User-Id": "alice"}
    question = "Total discount amount by promotion type in 2025"
    asked = client.post("/ask", json={"question": question}, headers=headers).json()
    r = client.post("/feedback", json={"query_id": asked["query_id"], "rating": "up"}, headers=headers)
    assert r.status_code == 201 and r.json()["delivery"] == "direct"
    [candidate] = app_rt.store.candidates("pending")
    assert candidate.question == question
    app_rt.review(candidate.candidate_id, True, "tester")
    assert app_rt.index.counts()["example"] == 61
    again = client.post("/ask", json={"question": question}, headers=headers).json()
    assert again["example_id"] == f"fb{candidate.candidate_id}"


def test_feedback_errors(client):
    asked = client.post("/ask", json={"question": "How many stores are there?"}, headers={"X-User-Id": "alice"}).json()
    other = client.post(
        "/feedback", json={"query_id": asked["query_id"], "rating": "down"}, headers={"X-User-Id": "bob"}
    )
    assert other.status_code == 403
    missing = client.post("/feedback", json={"query_id": "0" * 32, "rating": "up"})
    assert missing.status_code == 404
    assert client.post("/feedback", json={"query_id": "nope", "rating": "up"}).status_code == 422


def test_history_is_per_user(client):
    client.post("/ask", json={"question": "How many stores are there?"}, headers={"X-User-Id": "alice"})
    client.post("/ask", json={"question": "How many products are there?"}, headers={"X-User-Id": "bob"})
    items = client.get("/history", headers={"X-User-Id": "alice"}).json()["items"]
    assert [i["question"] for i in items] == ["How many stores are there?"]


def test_api_keys_and_tenant_scope(auth_client):
    assert auth_client.post("/ask", json={"question": "How many stores?"}).status_code == 401
    assert auth_client.get("/schema", headers={"X-API-Key": "wrong"}).status_code == 401
    r = auth_client.post(
        "/ask",
        json={"question": "Net revenue by store region in 2025"},
        headers={"X-API-Key": WEST_KEY, "X-Tenant": "East"},
    )
    assert [row[0] for row in r.json()["rows"]] == ["West"]
    r = auth_client.post(
        "/ask", json={"question": "Net revenue by store region in 2025"}, headers={"X-API-Key": API_KEY}
    )
    assert len(r.json()["rows"]) == 4
    assert auth_client.get("/healthz").status_code == 200


def test_rate_limit(make_runtime):
    client = TestClient(create_app(make_runtime(rate_limit_per_minute=2)))
    codes = [client.post("/ask", json={"question": "How many stores are there?"}).status_code for _ in range(3)]
    assert codes == [200, 200, 429]
    assert "sql_rate_limited_total" in client.get("/metrics").text


def test_evaluation_endpoint(make_runtime, tmp_path):
    rt = make_runtime(eval_report_path=tmp_path / "missing.json")
    client = TestClient(create_app(rt))
    assert client.get("/evaluation").status_code == 404
    (tmp_path / "missing.json").write_text(json.dumps({"summary": {"execution_accuracy": 0.5}}))
    assert client.get("/evaluation").json()["source"] == "file"
    rt.store.save_eval_run("stand-in-rules", {"execution_accuracy": 0.9}, {"summary": {"execution_accuracy": 0.9}})
    body = client.get("/evaluation").json()
    assert body["source"] == "store" and body["summary"]["execution_accuracy"] == 0.9
