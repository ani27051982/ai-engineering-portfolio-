# Tests for the HTTP API: queries, document writes, auth, rate limits, entities,
# communities and metrics.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

from .conftest import API_KEY

NEW_DOC = """---
id: team-ops
title: Operations Excellence team
type: team
entity: Operations Excellence
---

# Operations Excellence team

The Operations Excellence team is led by Priya Raman.
"""


class FakePublisher:
    def __init__(self, fail: bool = False) -> None:
        self.fail = fail
        self.sent: list[tuple[str, str | None]] = []

    def publish_ingested(self, doc, correlation_id=None):
        if self.fail:
            raise RuntimeError("broker down")
        self.sent.append((doc.doc_id, correlation_id))
        return {"topic": "kg.document.ingested", "partition": 0, "offset": len(self.sent) - 1}


def test_health_and_readiness(make_client):
    client = make_client(index=False)
    assert client.get("/healthz").json() == {"status": "ok"}
    ready = client.get("/readyz").json()
    assert ready["ready"] and ready["store"] == "memory" and ready["extractor"] == "pattern-stand-in"


def test_query_returns_citations_and_entity_path(make_client):
    client = make_client()
    r = client.post("/query", json={"question": "Who leads the team that owns the Ledger API?"})
    assert r.status_code == 200 and r.headers["X-Cache"] == "miss"
    body = r.json()
    assert "Dana Whitlock" in body["answer"] and body["citations"] and body["entity_path"]
    again = client.post("/query", json={"question": "who leads the team that owns the  Ledger API?"})
    assert again.headers["X-Cache"] == "hit" and again.json()["answer"] == body["answer"]


def test_query_validation(make_client):
    client = make_client(index=False)
    assert client.post("/query", json={"question": "hi"}).status_code == 422
    assert client.post("/query", json={"question": "Who leads Payments?", "mode": "graph"}).status_code == 422


def test_writes_need_a_key(make_client):
    assert make_client(api_keys=(), index=False).post("/index", json={}).status_code == 503
    client = make_client(index=False)
    assert client.post("/index", json={}).status_code == 401
    assert client.post("/index", json={}, headers={"X-API-Key": "wrong"}).status_code == 401


def test_post_document_indexes_in_process_without_kafka(make_client):
    client = make_client()
    headers = {"X-API-Key": API_KEY}
    r = client.post("/documents", json={"content": NEW_DOC}, headers=headers)
    assert r.status_code == 201 and r.json()["status"] == "indexed" and r.json()["chunks_extracted"] == 1
    assert client.post("/documents", json={"content": NEW_DOC}, headers=headers).status_code == 200
    answer = client.post("/query", json={"question": "Who leads the Operations Excellence team?"}).json()
    assert "Priya Raman" in answer["answer"]
    assert any(d["doc_id"] == "team-ops" and d["indexed"] for d in client.get("/documents").json())


def test_post_document_publishes_with_kafka(make_client):
    publisher = FakePublisher()
    client = make_client(publisher=publisher)
    r = client.post("/documents", json={"content": NEW_DOC}, headers={"X-API-Key": API_KEY, "X-Request-Id": "req-1"})
    assert r.status_code == 202 and r.json()["status"] == "queued"
    assert publisher.sent == [("team-ops", "req-1")]


def test_post_document_returns_503_when_the_bus_is_down(make_client):
    client = make_client(publisher=FakePublisher(fail=True))
    r = client.post("/documents", json={"content": NEW_DOC}, headers={"X-API-Key": API_KEY})
    assert r.status_code == 503 and r.headers["Retry-After"] == "5"


def test_bad_document_is_422(make_client):
    client = make_client(index=False)
    r = client.post("/documents", json={"content": "no id here"}, headers={"X-API-Key": API_KEY})
    assert r.status_code == 422


def test_index_endpoint(make_client):
    client = make_client(index=False)
    r = client.post("/index", json={"mode": "incremental"}, headers={"X-API-Key": API_KEY})
    assert r.status_code == 200 and r.json()["run"]["status"] == "succeeded"


def test_entity_and_communities(make_client):
    client = make_client()
    communities = client.get("/communities?level=0").json()
    assert communities and all(c["level"] == 0 and c["title"] for c in communities)
    answer = client.post("/query", json={"question": "Who leads the Payments team?", "mode": "local"}).json()
    entity_id = answer["entity_path"][0]["id"]
    entity = client.get(f"/entities/{entity_id}").json()
    assert entity["neighbours"] and entity["communities"]
    assert client.get("/entities/e_missing").status_code == 404


def test_rate_limit(make_client):
    client = make_client(index=False, rate_limit_per_minute=2)
    codes = [client.post("/query", json={"question": "Who leads Payments?"}).status_code for _ in range(3)]
    assert codes[:2] == [200, 200] and codes[2] == 429


def test_metrics(make_client):
    client = make_client()
    client.post("/query", json={"question": "Who leads the Payments team?"})
    text = client.get("/metrics").text
    assert "kg_queries_total" in text and "kg_query_duration_seconds_bucket" in text
    assert 'kg_graph_objects{kind="entities"}' in text or "kg_graph_objects" in text


def test_entity_search_matches_names_and_aliases(make_client):
    client = make_client()
    everything = client.get("/entities?limit=500").json()
    assert everything and [e["degree"] for e in everything] == sorted((e["degree"] for e in everything), reverse=True)
    payments = client.get("/entities", params={"q": "payments"}).json()
    assert payments and all("payments" in " ".join([e["name"], *e["aliases"]]).lower() for e in payments)
    person = next(e for e in everything if e["type"] == "PERSON")
    found = client.get("/entities", params={"q": person["name"].upper(), "type": "person"}).json()
    assert found[0]["id"] == person["id"] and all(e["type"] == "PERSON" for e in found)
    assert client.get("/entities", params={"q": "no such thing anywhere"}).json() == []
    assert len(client.get("/entities?limit=3").json()) == 3
    assert client.get("/entities?limit=0").status_code == 422


def test_community_detail_has_report_members_and_children(make_client):
    client = make_client()
    everything = client.get("/communities").json()
    parent = next(c for c in everything if c["level"] == 1)
    detail = client.get(f"/communities/{parent['id']}").json()
    assert detail["level"] == 1 and detail["size"] == len(detail["members"]) == parent["size"]
    assert detail["report"]["title"] == parent["title"]
    assert len(detail["report"]["findings"]) == parent["findings"]
    assert all({"summary", "explanation", "chunk_ids"} <= set(f) for f in detail["report"]["findings"])
    children = {c["id"] for c in everything if c["parent_id"] == parent["id"]}
    assert children and {c["id"] for c in detail["children"]} == children
    assert all(c["level"] == 0 for c in detail["children"])
    degrees = [m["degree"] for m in detail["members"]]
    assert degrees == sorted(degrees, reverse=True)
    assert client.get("/communities/c_missing").status_code == 404


def test_evaluation_report_is_served_when_present(make_client, tmp_path):
    missing = make_client(index=False, eval_report_path=tmp_path / "none.json")
    assert missing.get("/evaluation").status_code == 404
    report = tmp_path / "eval_report.json"
    report.write_text('{"overall": {"auto": {"questions": 2, "fact_recall": 1.0}}}', encoding="utf-8")
    client = make_client(index=False, eval_report_path=report)
    assert client.get("/evaluation").json()["overall"]["auto"]["fact_recall"] == 1.0
