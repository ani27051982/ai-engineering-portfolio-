# Tests for the HTTP API: alert runs, validation, approval flow, SSE stream,
# health, metrics and Kafka mode.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json

import pytest
from fastapi.testclient import TestClient

from incident_agents.api import create_app

KEY = "test-approver-key"
S11 = "s11-upstream-payment-provider"
S05 = "s05-memory-leak-recommendations"


def alert(scenario: str, service: str, **kw):
    return {
        "service": service,
        "signal": "error_rate",
        "summary": f"{service} errors",
        "scenario": scenario,
        **kw,
    }


@pytest.fixture
def client(make_platform):
    return TestClient(create_app(make_platform(approver_api_keys=(KEY,))))


def test_alert_runs_to_mitigation_in_the_background(client):
    r = client.post("/alerts", json=alert(S05, "recommendations"))
    assert r.status_code == 202
    incident_id = r.json()["incident_id"]
    body = client.get(f"/incidents/{incident_id}").json()
    assert body["incident"]["status"] == "mitigated"
    assert body["state"]["actions"][0]["action"] == "restart_pods"
    assert body["steps"][0]["node"] == "triage"
    assert any(e["tool"] == "query_metrics" for e in body["evidence"])
    listed = client.get("/incidents", params={"status": "mitigated"}).json()["incidents"]
    assert [i["id"] for i in listed] == [incident_id]


def test_alert_validation(client):
    assert client.post("/alerts", json=alert("no-such-scenario", "checkout")).status_code == 422
    assert client.post("/alerts", json=alert(S05, "Checkout!")).status_code == 422
    assert client.post("/alerts", json={**alert(S05, "search"), "extra": 1}).status_code == 422
    assert client.get("/incidents/inc-missing").status_code == 404


def test_approval_flow_and_its_guards(client):
    incident_id = client.post("/alerts", json=alert(S11, "checkout")).json()["incident_id"]
    body = client.get(f"/incidents/{incident_id}").json()
    assert body["incident"]["status"] == "awaiting_approval"
    assert body["pending_approval"]["action"]["action"] == "failover_dependency"
    decision = {"decision": "approve", "approver": "alice", "reason": "provider is down"}
    url = f"/incidents/{incident_id}/approvals"
    assert client.post(url, json=decision).status_code == 401
    assert client.post(url, json=decision, headers={"X-API-Key": "wrong"}).status_code == 401
    assert (
        client.post(url, json={**decision, "reason": ""}, headers={"X-API-Key": KEY}).status_code
        == 422
    )
    r = client.post(url, json=decision, headers={"X-API-Key": KEY})
    assert r.status_code == 200 and r.json()["approval"]["status"] == "approved"
    assert client.get(f"/incidents/{incident_id}").json()["incident"]["status"] == "mitigated"
    assert client.post(url, json=decision, headers={"X-API-Key": KEY}).status_code == 409
    audit = client.get(f"/incidents/{incident_id}/audit").json()
    assert audit["chain_ok"]
    assert {"tool_call", "policy", "approval", "action"} <= {e["kind"] for e in audit["entries"]}


def test_reject_escalates(client):
    incident_id = client.post("/alerts", json=alert(S11, "checkout")).json()["incident_id"]
    r = client.post(
        f"/incidents/{incident_id}/approvals",
        headers={"X-API-Key": KEY},
        json={"decision": "reject", "approver": "bob", "reason": "not now"},
    )
    assert r.status_code == 200
    body = client.get(f"/incidents/{incident_id}").json()
    assert body["incident"]["status"] == "escalated" and body["state"]["actions"] == []


def test_approvals_are_disabled_without_keys(make_platform):
    client = TestClient(create_app(make_platform()))
    incident_id = client.post("/alerts", json=alert(S11, "checkout")).json()["incident_id"]
    r = client.post(
        f"/incidents/{incident_id}/approvals",
        headers={"X-API-Key": "x"},
        json={"decision": "approve", "approver": "a", "reason": "yes please"},
    )
    assert r.status_code == 503


def test_stream_replays_the_trace_as_server_sent_events(client):
    incident_id = client.post("/alerts", json=alert(S05, "recommendations")).json()["incident_id"]
    with client.stream("GET", f"/incidents/{incident_id}/stream", params={"poll_s": 0.05}) as r:
        assert r.headers["content-type"].startswith("text/event-stream")
        text = "".join(r.iter_text())
    events = [b for b in text.split("\n\n") if b.startswith("id:")]
    nodes = [json.loads(b.split("data: ", 1)[1])["node"] for b in events]
    assert nodes[0] == "triage" and nodes[-1] == "communicate"
    assert 'event: end\ndata: {"status": "mitigated"}' in text


def test_health_readiness_and_metrics(client):
    assert client.get("/healthz").json() == {"status": "ok"}
    ready = client.get("/readyz")
    assert ready.status_code == 200 and ready.json()["checks"] == {
        "store": True,
        "coordination": True,
    }
    client.post("/alerts", json=alert(S05, "recommendations"))
    text = client.get("/metrics").text
    assert 'agentops_alerts_received_total{service="recommendations"} 1' in text
    assert 'agentops_incidents{status="mitigated"} 1' in text
    assert "agentops_runs_finished_total" in text


def test_kafka_ingest_mode_publishes_instead_of_running(make_platform):
    platform = make_platform(ingest_mode="kafka")
    client = TestClient(create_app(platform))
    r = client.post("/alerts", json=alert(S05, "recommendations"))
    assert r.status_code == 202 and r.json()["outcome"] == "queued"
    records = platform.publisher.records("alert.fired")
    assert records[0].key == b"recommendations"
    assert platform.store.list_incidents() == []


def test_scenarios_list_what_an_alert_needs_and_no_answers(client):
    scenarios = client.get("/scenarios").json()["scenarios"]
    ids = [s["id"] for s in scenarios]
    assert ids == sorted(ids) and S11 in ids and S05 in ids
    s11 = next(s for s in scenarios if s["id"] == S11)
    assert set(s11) == {"id", "title", "description", "tags", "alert"}
    assert set(s11["alert"]) == {"service", "signal", "summary", "value"}
    for field in ("expected", "fault", "injections", "red_herrings"):
        assert field not in json.dumps(scenarios)
    a = s11["alert"]
    body = {k: a[k] for k in ("service", "signal", "summary")} | {"scenario": S11}
    assert client.post("/alerts", json=body).status_code == 202
