# Unit tests of the HTTP API with FastAPI's TestClient over an in-memory platform: ingest with
# API keys and rate limits, trace list and span tree, metric summaries, alerts, offline runs and
# the gate, health, readiness and the Prometheus exposition.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

from dataclasses import replace

import pytest
from fastapi.testclient import TestClient

from llmobs.api import create_app
from llmobs.platform import Platform
from tests.conftest import hex_id, make_span


def agent_trace(trace: int, start_min: float = 0, llm_ms: float = 800, status: str = "OK") -> list[dict]:
    tid = hex_id(trace, 32)
    root, tool, llm = (hex_id(trace * 10 + k, 16) for k in (1, 2, 3))
    start = start_min * 60_000
    return [
        make_span(tid, llm, parent=root, start_ms=start + 30, duration_ms=llm_ms, status=status),
        make_span(tid, root, kind="agent", start_ms=start, duration_ms=llm_ms + 40),
        make_span(tid, tool, parent=root, kind="tool", start_ms=start, duration_ms=30),
    ]


def test_ingest_and_read_a_trace_tree(client):
    response = client.post("/v1/traces", json={"spans": agent_trace(1)})
    assert response.status_code == 200 and response.json()["accepted"] == 3
    assert response.headers["X-Request-ID"]
    tree = client.get(f"/v1/traces/{hex_id(1, 32)}").json()
    assert [(s["kind"], s["depth"], s["offset_ms"]) for s in tree["spans"]] == [
        ("agent", 0, 0.0),
        ("tool", 1, 0.0),
        ("llm", 1, 30.0),
    ]
    assert tree["duration_ms"] == 840.0 and tree["status"] == "OK"
    assert tree["cost_usd"] == pytest.approx(0.00045)
    llm = tree["spans"][2]
    assert llm["model"] == "standin-pro" and llm["start_time"].endswith("Z")
    # support.answer samples half the traces; whatever was sampled is attached to its span
    assert all(e["span_id"] == llm["span_id"] for e in llm["evals"])
    assert client.get("/v1/traces/" + "f" * 32).status_code == 404


def test_trace_list_filters(client):
    client.post("/v1/traces", json={"spans": agent_trace(1, 0, 800) + agent_trace(2, 1, 4000, status="ERROR")})
    listed = client.get("/v1/traces").json()["traces"]
    assert [t["trace_id"] for t in listed] == [hex_id(2, 32), hex_id(1, 32)]  # newest first
    assert listed[1] | {"start_time": None} == {
        "trace_id": hex_id(1, 32),
        "root_span_id": hex_id(11, 16),
        "name": "agent span",
        "kind": "agent",
        "app": "support-bot",
        "route": "support.answer",
        "status": "OK",
        "start_time": None,
        "duration_ms": 840.0,
        "span_count": 3,
        "cost_usd": 0.00045,
        "models": ["standin-pro"],
    }
    assert [t["trace_id"] for t in client.get("/v1/traces?status=ERROR").json()["traces"]] == [hex_id(2, 32)]
    assert len(client.get("/v1/traces?min_latency_ms=1000").json()["traces"]) == 1
    assert client.get("/v1/traces?model=nope").json()["traces"] == []
    assert len(client.get("/v1/traces?limit=1").json()["traces"]) == 1
    assert client.get("/v1/traces?status=MAYBE").status_code == 400
    assert client.get("/v1/traces?limit=0").status_code == 422


def test_metrics_summary(client):
    spans = [
        make_span(
            hex_id(i + 1, 32),
            hex_id(i + 1, 16),
            start_ms=i * 1000,
            duration_ms=100 * (i + 1),
            model="standin-lite" if i % 2 else "standin-pro",
        )
        for i in range(4)
    ]
    spans.append(make_span(hex_id(9, 32), hex_id(9, 16), start_ms=500, model="unknown-x", status="ERROR"))
    client.post("/v1/traces", json={"spans": spans})
    body = client.get("/v1/metrics/summary?window=5m&group_by=model").json()
    assert body["window"] == "5m" and body["end"] == "2026-12-01T00:00:03.400Z"
    groups = {g["key"]: g for g in body["groups"]}
    assert list(groups) == ["standin-lite", "standin-pro", "unknown-x"]
    pro = groups["standin-pro"]
    assert (pro["requests"], pro["errors"], pro["latency_ms"]) == (2, 0, {"p50": 100.0, "p95": 300.0, "p99": 300.0})
    assert pro["input_tokens"] == 200 and pro["cost_usd"] == pytest.approx(0.0009)
    unknown = groups["unknown-x"]
    assert (unknown["error_rate"], unknown["cost_usd"], unknown["unpriced_requests"]) == (1.0, None, 1)
    by_route = client.get("/v1/metrics/summary?window=1d&group_by=route").json()["groups"]
    assert [g["key"] for g in by_route] == ["support.answer"] and by_route[0]["requests"] == 5
    early = client.get("/v1/metrics/summary?window=5m&group_by=model&end=2026-11-30T00:00:00Z").json()
    assert early["groups"] == []
    assert client.get("/v1/metrics/summary?window=7m").status_code == 400
    assert client.get("/v1/metrics/summary?group_by=user").status_code == 400
    assert client.get("/v1/metrics/summary?end=yesterday").status_code == 400


def test_empty_summary(client):
    assert client.get("/v1/metrics/summary").json()["groups"] == []


def test_alert_evaluation_and_listing(client):
    # p95 over 2.5 s on support.answer with 3 requests in 15 minutes, held for 10 minutes
    client.post("/v1/traces", json={"spans": [s for i in range(3) for s in agent_trace(i + 1, i, 3000)]})
    first = client.post("/v1/alerts/evaluate?at=2026-12-01T00:05:00Z").json()
    assert first["transitions"] == [{"rule": "support-p95-latency", "from": "inactive", "to": "pending", "value": 3000.0}]
    client.post("/v1/alerts/evaluate?at=2026-12-01T00:15:00Z")
    alerts = client.get("/v1/alerts?state=firing").json()["alerts"]
    assert alerts[0]["rule"] == "support-p95-latency" and alerts[0]["labels"] == {"route": "support.answer"}
    assert alerts[0]["started_at"] == "2026-12-01T00:05:00.000Z" and alerts[0]["fired_at"] == "2026-12-01T00:15:00.000Z"
    assert client.get("/v1/alerts?state=resolved").json()["alerts"] == []
    assert client.get("/v1/alerts?state=odd").status_code == 400
    assert client.post("/v1/alerts/evaluate?at=noon").status_code == 400


def test_bad_bodies(client):
    assert client.post("/v1/traces", content=b"{not json").status_code == 400
    assert client.post("/v1/traces", json={"nope": 1}).status_code == 400
    assert client.post("/v1/traces", json={"spans": [{}] * 1001}).status_code == 413


def test_api_keys_and_rate_limit(settings, shared):
    keyed = Platform.build(replace(settings, api_keys=frozenset({"k-1"}), ingest_rate_per_min=2), shared=shared)
    with TestClient(create_app(keyed)) as c:
        assert c.post("/v1/traces", json={"spans": []}).status_code == 401
        assert c.post("/v1/traces", json={"spans": []}, headers={"X-API-Key": "wrong"}).status_code == 401
        ok = {"X-API-Key": "k-1"}
        assert c.post("/v1/traces", json={"spans": []}, headers=ok).status_code == 200
        assert c.post("/v1/traces", json={"spans": []}, headers=ok).status_code == 200
        limited = c.post("/v1/traces", json={"spans": []}, headers=ok)
        assert limited.status_code == 429 and 1 <= int(limited.headers["Retry-After"]) <= 60
        assert "llmobs_ingest_rate_limited_total 1.0" in c.get("/metrics").text
        # The other write endpoints need the key too; reads stay open (the dashboard has no key).
        assert c.post("/v1/alerts/evaluate?at=2026-12-01T00:05:00Z").status_code == 401
        assert c.post("/v1/alerts/evaluate?at=2026-12-01T00:05:00Z", headers=ok).status_code == 200
        assert c.post("/v1/offline/runs", json={"run_id": "x"}).status_code == 401
        assert c.post("/v1/offline/runs", json={"run_id": "x"}, headers=ok).status_code == 400
        assert c.get("/v1/alerts").status_code == 200


def test_offline_runs_and_compare(client, platform, items):
    from llmobs.offline import run_offline

    for variant in ("pro", "lite"):
        report = run_offline(
            variant,
            items,
            platform.shared.variants,
            platform.shared.prices,
            platform.evaluators,
            platform.redactor,
            dataset_name="offline_eval.jsonl",
        )
        assert client.post("/v1/offline/runs", json=report).status_code == 201
    runs = client.get("/v1/offline/runs").json()["runs"]
    assert {r["run_id"] for r in runs} == {"offline-pro", "offline-lite"} and "items" not in runs[0]
    assert len(client.get("/v1/offline/runs/offline-lite").json()["items"]) == 48
    verdict = client.get("/v1/offline/compare?baseline=offline-pro&candidate=offline-lite").json()
    assert verdict["passed"] is False and "evaluator:json_schema" in verdict["failures"]
    assert client.get("/v1/offline/compare?baseline=offline-pro&candidate=nope").status_code == 404
    assert client.get("/v1/offline/runs/nope").status_code == 404
    assert client.post("/v1/offline/runs", json={"run_id": "x"}).status_code == 400


def test_health_readiness_and_metrics(client):
    assert client.get("/healthz").json()["status"] == "ok"
    ready = client.get("/readyz").json()
    assert ready["status"] == "ready" and ready["store"] == "memory" and ready["checks"]["outbox_pending"] == 0
    client.post("/v1/traces", json={"spans": agent_trace(1)})
    text = client.get("/metrics").text
    assert 'llmobs_spans_ingested_total{app="support-bot",model="standin-pro",route="support.answer",status="OK"} 1.0' in text
    assert "llmobs_llm_latency_seconds_bucket" in text and 'llmobs_tokens_total{direction="input"' in text
    assert "llmobs_outbox_pending 0.0" in text
