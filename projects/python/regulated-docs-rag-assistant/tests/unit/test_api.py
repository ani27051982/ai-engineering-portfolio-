# Unit tests for the HTTP API with FastAPI's TestClient: every endpoint, validation errors, the
# API key on writes, rate limiting and the request id header.
#
# Author: Animesh Kumar Dubey

from fastapi.testclient import TestClient

from regrag.api import create_app
from regrag.assistant import Assistant
from regrag.store import MemoryStore

from ..conftest import offline_settings


def test_ask_and_audit(client):
    r = client.post("/v1/ask", json={"question": "How often are high risk customers reviewed?"})
    assert r.status_code == 200
    body = r.json()
    assert r.headers["x-request-id"] == body["request_id"]
    assert body["citations"][0]["chunk_id"] == "kyc-cdd-policy:3.1:3.2:1" and not body["refused"]
    audit = client.get(f"/v1/audit/{body['request_id']}").json()
    assert audit["answer"] == body["answer"] and audit["retrieved"][0]["chunk_id"] == "kyc-cdd-policy:3.1:3.2:1"
    assert client.get("/v1/audit/" + "0" * 32).status_code == 404
    assert client.get("/v1/audit?limit=5").json()[0]["request_id"] == body["request_id"]


def test_refusal_over_http(client):
    body = client.post("/v1/ask", json={"question": "Is it legal to keep card data for ten years?"}).json()
    assert body["refused"] and body["refusal_reason"] == "REQUIRES_PROFESSIONAL_ADVICE"


def test_search_modes_and_validation(client):
    for mode in ("hybrid", "bm25", "dense"):
        r = client.post("/v1/search", json={"query": "chargeback time limit", "k": 3, "mode": mode})
        assert r.status_code == 200 and len(r.json()["results"]) == 3
    assert client.post("/v1/search", json={"query": "x", "mode": "fuzzy"}).status_code == 422
    assert client.post("/v1/search", json={"query": "x", "k": 0}).status_code == 422
    assert client.post("/v1/ask", json={"question": ""}).status_code == 422
    assert client.post("/v1/ask", json={"question": "x", "as_of": "not a date"}).status_code == 422


def test_as_of_over_http(client):
    body = client.post("/v1/search", json={"query": "deletion run", "k": 3, "as_of": "2023-01-01"}).json()
    assert all(r["version"] != "2.0" for r in body["results"] if r["doc_id"] == "data-retention-policy")


def test_documents_and_sections(client):
    docs = client.get("/v1/documents").json()
    assert len(docs) == 9 and sum(d["in_force"] for d in docs) == 8
    sec = client.get("/v1/documents/kyc-cdd-policy/versions/3.1/sections/3.2").json()
    assert sec["heading"] == "Periodic review"
    assert client.get("/v1/documents/kyc-cdd-policy/versions/3.1/sections/99").status_code == 404


def test_ingest_reindex_and_upload(client):
    r = client.post("/v1/ingest")
    assert r.status_code == 200 and r.json()["chunks"] == 71
    doc = ("---\ndoc_id: test-note\ntitle: Test Note\nversion: 1\neffective_date: 2024-01-01\nowner: QA\n"
           "supersedes:\n---\n\n## 1 Scope\n\nThe test note covers complaint escalation drills.\n")
    r = client.post("/v1/ingest", json={"document": doc, "filename": "test-note.md"})
    assert r.status_code == 201 and r.json()["doc_id"] == "test-note"
    assert client.post("/v1/ingest", json={"document": doc, "filename": "test-note.md"}).status_code == 200
    r = client.post("/v1/ingest", json={"document": "nothing", "filename": "x.md"})
    assert r.status_code == 400 and "front matter" in r.json()["detail"]
    assert client.post("/v1/ingest", json={"document": doc, "filename": "../etc/passwd"}).status_code == 422


def test_api_key_and_rate_limit():
    s = offline_settings(api_keys=("secret-key",), ask_rate_limit=2)
    a = Assistant(s, store=MemoryStore())
    a.ingest_folder()
    with TestClient(create_app(a)) as c:
        assert c.post("/v1/ingest").status_code == 401
        assert c.post("/v1/ingest", headers={"X-API-Key": "wrong"}).status_code == 401
        assert c.post("/v1/ingest", headers={"X-API-Key": "secret-key"}).status_code == 200
        codes = [c.post("/v1/ask", json={"question": "How long are complaint files kept?"}).status_code
                 for _ in range(3)]
        assert codes == [200, 200, 429]


def test_health_ready_metrics_stats_and_eval(client):
    assert client.get("/healthz").json()["chunks"] == 71
    assert client.get("/readyz").json() == {"ready": True, "checks": {"index": True, "store": True}}
    client.post("/v1/ask", json={"question": "What is a good recipe for banana bread?"})
    assert client.get("/v1/stats").json()["refusal_stats"] == {"OUT_OF_SCOPE": 1}
    text = client.get("/metrics").text
    assert 'regrag_ask_total{mode="hybrid",outcome="refused",reason="OUT_OF_SCOPE"} 1' in text
    assert "regrag_http_requests_total" in text
    report = client.post("/v1/eval/run", json={"config": "good", "include_items": False}).json()
    assert report["config"]["items"] == 79 and "items" not in report
    assert client.get("/healthz", headers={"x-request-id": "abc"}).headers["x-request-id"] == "abc"
