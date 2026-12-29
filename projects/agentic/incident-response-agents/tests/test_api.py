# Tests for the HTTP API: alert runs, validation, approval flow, SSE stream,
# health, metrics and Kafka mode.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import time

import psycopg
import pytest
import redis
from fastapi.testclient import TestClient

from incident_agents.api import create_app
from incident_agents.engine.graph import SimulatedCrash
from incident_agents.service import IncidentService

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


def pending_id(client, incident_id: str) -> str:
    return client.get(f"/incidents/{incident_id}").json()["pending_approval"]["id"]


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
    decision = {
        "approval_id": body["pending_approval"]["id"],
        "decision": "approve",
        "approver": "alice",
        "reason": "provider is down",
    }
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
        json={
            "approval_id": pending_id(client, incident_id),
            "decision": "reject",
            "approver": "bob",
            "reason": "not now",
        },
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
        json={
            "approval_id": pending_id(client, incident_id),
            "decision": "approve",
            "approver": "a",
            "reason": "yes please",
        },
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


# input and outages --------------------------------------------------------------------------------


def test_a_decision_names_its_approval(client):
    incident_id = client.post("/alerts", json=alert(S11, "checkout")).json()["incident_id"]
    url, headers = f"/incidents/{incident_id}/approvals", {"X-API-Key": KEY}
    body = {"decision": "approve", "approver": "alice", "reason": "provider is down"}
    assert client.post(url, json=body, headers=headers).status_code == 422  # which one?
    r = client.post(url, json={**body, "approval_id": "apr-other"}, headers=headers)
    assert r.status_code == 409
    assert pending_id(client, incident_id)  # still pending


def test_the_second_of_two_approvers_gets_a_conflict(client):
    incident_id = client.post("/alerts", json=alert(S11, "checkout")).json()["incident_id"]
    store = client.app.state.platform.store
    seen = pending_id(client, incident_id)
    # both requests passed every check, the other one was a little faster
    pending = store.pending_approval
    store.pending_approval = lambda i: {**store.get_approval(seen), "status": "pending"}
    store.decide_approval(seen, "rejected", "bob", "no")
    body = {
        "approval_id": seen,
        "decision": "approve",
        "approver": "alice",
        "reason": "provider is down",
    }
    r = client.post(f"/incidents/{incident_id}/approvals", json=body, headers={"X-API-Key": KEY})
    store.pending_approval = pending
    assert r.status_code == 409 and "already rejected" in r.json()["detail"]


@pytest.mark.parametrize(
    "change",
    [{"service": "billing"}, {"summary": "a\x00b"}, {"alert_id": "alt-\x00"}, {"value": "NaN"}],
    ids=["unknown service", "nul summary", "nul id", "nan"],
)
@pytest.mark.parametrize("mode", ["sync", "kafka"])
def test_an_alert_that_cannot_be_handled_is_refused(make_platform, mode, change):
    platform = make_platform(ingest_mode=mode)
    r = TestClient(create_app(platform)).post("/alerts", json={**alert(S05, "search"), **change})
    assert r.status_code == 422
    assert platform.publisher.records("alert.fired") == [] == platform.store.list_incidents()


def test_a_key_with_other_characters_is_only_a_wrong_key(client):
    incident_id = client.post("/alerts", json=alert(S11, "checkout")).json()["incident_id"]
    r = client.post(
        f"/incidents/{incident_id}/approvals",
        headers={"X-API-Key": "clé".encode("latin-1")},
        json={"approval_id": "a", "decision": "approve", "approver": "a", "reason": "yes"},
    )
    assert r.status_code == 401
    assert client.get("/incidents/inc%00x").status_code == 422
    assert client.get("/incidents", params={"status": "a\x00"}).status_code == 422


def test_a_large_body_is_refused(client):
    r = client.post("/alerts", json=alert(S05, "search", extra="x" * 70_000))
    assert r.status_code == 413
    chunks = (b"x" * 1000 for _ in range(100))  # no Content-Length
    assert client.post("/alerts", content=chunks).status_code == 413


def test_an_outage_is_a_503_and_stores_nothing(make_platform, monkeypatch):
    platform = make_platform()
    client = TestClient(create_app(platform), raise_server_exceptions=False)

    def down(*args):
        raise redis.exceptions.ConnectionError("refused")

    monkeypatch.setattr(platform.coord, "claim_dedup", down)
    r = client.post("/alerts", json=alert(S05, "recommendations"))
    assert r.status_code == 503 and r.headers["retry-after"] == "5"
    assert platform.store.list_incidents() == []
    monkeypatch.undo()
    monkeypatch.setattr(
        platform.store, "get_incident", lambda i: (_ for _ in ()).throw(psycopg.DataError("x"))
    )
    assert client.get("/incidents/inc-1").status_code == 500


def test_an_alert_the_broker_did_not_take_is_not_accepted(make_platform, monkeypatch):
    platform = make_platform(ingest_mode="kafka")

    def down(*args, **kw):
        raise RuntimeError("Kafka did not acknowledge")

    monkeypatch.setattr(platform.publisher, "publish", down)
    r = TestClient(create_app(platform)).post("/alerts", json=alert(S05, "recommendations"))
    assert r.status_code == 503


def test_readiness_needs_redis_only_where_alerts_need_it(make_platform, monkeypatch):
    for mode, status in (("kafka", 200), ("sync", 503)):
        platform = make_platform(ingest_mode=mode)
        monkeypatch.setattr(platform.coord, "ping", lambda: False)
        r = TestClient(create_app(platform)).get("/readyz")
        assert r.status_code == status, mode
        assert r.json()["checks"] == {"store": True, "coordination": False}


def test_counts_cover_every_incident(client):
    store = client.app.state.platform.store
    for n in range(510):
        store.incidents[f"inc-{n}"] = {
            "id": f"inc-{n}",
            "scenario": S05,
            "status": "mitigated",
            "created_at": "2026-01-01T00:00:00+00:00",
        }
    assert 'agentops_incidents{status="mitigated"} 510' in client.get("/metrics").text
    body = client.get("/incidents", params={"status": "escalated"}).json()
    assert body == {"incidents": [], "counts": {"mitigated": 510}}


def test_the_audit_view_reads_the_log_once_and_notices_a_change(client, monkeypatch):
    first = client.post("/alerts", json=alert(S05, "recommendations")).json()["incident_id"]
    store = client.app.state.platform.store
    read = []
    entries = store.audit_entries

    def counting(incident_id=None, after_seq=0, limit=None):
        out = entries(incident_id, after_seq, limit)
        if incident_id is None:
            read.append(len(out))
        return out

    monkeypatch.setattr(store, "audit_entries", counting)
    url = f"/incidents/{first}/audit"
    total = len(store.audit)
    assert client.get(url).json()["chain_message"].startswith(f"{total} entries verified")
    assert client.get(url).json()["chain_ok"]
    assert read == [total, 0]  # the second request had nothing new to verify
    store.audit[2]["outcome"] = "denied"
    body = client.get(url).json()
    assert body["chain_ok"] is False and "entry 3" in body["chain_message"]


def test_the_stream_ends_after_the_postmortem_not_at_mitigated(make_platform):
    """The run is ``mitigated`` before the communicator has written anything."""
    platform = make_platform()
    service = IncidentService(platform)
    with pytest.raises(SimulatedCrash):
        service.handle_alert(service.alert_for(platform.scenarios[S05]), crash_after_step=7)
    (run,) = platform.store.stale_runs(-1)
    assert run["status"] == "mitigated" and run["next_node"] == "communicate"
    client = TestClient(create_app(platform))
    params = {"poll_s": 0.05, "timeout_s": 1}
    url = f"/incidents/{run['incident_id']}/stream"
    assert '{"status": "timeout"}' in client.get(url, params=params).text
    service.resume(run["id"])
    assert '{"status": "mitigated"}' in client.get(url, params=params).text


def test_the_api_resumes_runs_when_it_drives_them_itself(make_platform):
    platform = make_platform()
    service = IncidentService(platform)
    service.handle_alert(service.alert_for(platform.scenarios[S05]), run=False)
    (run,) = platform.store.runs.values()
    run["updated_at"] = "2026-01-01T00:00:00+00:00"  # its process died long ago
    with TestClient(create_app(platform)) as client:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            (incident,) = client.get("/incidents").json()["incidents"]
            if incident["status"] == "mitigated":
                break
            time.sleep(0.05)
        assert incident["status"] == "mitigated"
    assert client.app.state.service.stop.is_set()  # runs still going end at a checkpoint
