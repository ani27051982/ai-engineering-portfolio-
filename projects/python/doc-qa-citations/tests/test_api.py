# Author: Animesh Kumar Dubey

"""HTTP API: auth on uploads, upload rules, listing, search and ask."""

import pytest

from tests.conftest import API_KEY, SAMPLE_DIR

HEADERS = {"X-API-Key": API_KEY}


def upload(client, name: str, data: bytes, headers=HEADERS):
    return client.post("/documents", files={"file": (name, data)}, headers=headers)


def test_health_reports_counts_and_components(make_client):
    body = make_client(ingest_sample=True).get("/health").json()
    assert body["status"] == "ok"
    assert body["documents"] == 5 and body["chunks"] > 0
    assert body["embedder"].startswith("hashing-stand-in")
    assert body["generator"] == "extractive-stand-in"
    assert body["modes"] == ["bm25", "vector", "hybrid"]  # the pg modes need PostgreSQL


def test_uploads_disabled_without_configured_key(make_client):
    client = make_client(api_key=None)
    assert upload(client, "a.txt", b"Some text here.").status_code == 503


@pytest.mark.parametrize("headers", [{}, {"X-API-Key": "wrong"}])
def test_upload_rejects_missing_or_wrong_key(make_client, headers):
    assert upload(make_client(), "a.txt", b"Some text here.", headers).status_code == 401


def test_upload_pdf_then_duplicate_is_idempotent(make_client):
    client = make_client()
    data = (SAMPLE_DIR / "travel-expense-policy.pdf").read_bytes()
    first = upload(client, "travel-expense-policy.pdf", data)
    assert first.status_code == 201
    assert first.json()["created"] is True and first.json()["pages"] == 4
    second = upload(client, "copy-of-travel.pdf", data).json()
    assert second["created"] is False and second["id"] == first.json()["id"]
    docs = client.get("/documents").json()["documents"]
    assert [d["title"] for d in docs] == ["Travel and Expense Policy"]


def test_upload_rejects_unsupported_and_unreadable_files(make_client):
    client = make_client()
    assert upload(client, "data.csv", b"a,b").status_code == 415
    assert upload(client, "scan.pdf", b"%PDF-1.4 nothing").status_code == 422


@pytest.mark.parametrize("mode", ["bm25", "vector", "hybrid"])
def test_search_modes(make_client, mode):
    client = make_client(ingest_sample=True)
    body = client.post("/search", json={"query": "hotel limit per night in Paris", "mode": mode,
                                        "k": 3}).json()
    assert body["mode"] == mode and len(body["results"]) == 3
    top = body["results"][0]
    assert (top["title"], top["page"]) == ("Travel and Expense Policy", 2)
    if mode == "hybrid":
        assert top["bm25"]["rank"] >= 1 and top["vector"]["rank"] >= 1


def test_search_validates_input(make_client):
    client = make_client()
    assert client.post("/search", json={"query": "x", "mode": "fuzzy"}).status_code == 422
    assert client.post("/search", json={"query": ""}).status_code == 422


def test_ask_returns_answer_citations_and_scores(make_client):
    client = make_client(ingest_sample=True)
    body = client.post("/ask", json={"question": "How long must passwords be?"}).json()
    assert not body["refused"]
    assert "14 characters" in body["answer"]
    citation = body["citations"][0]
    assert (citation["title"], citation["page"]) == ("IT Security Policy", 2)
    assert "14 characters" in citation["snippet"]
    assert body["sources"][0]["n"] == 1
    assert {"bm25", "vector", "score"} <= body["sources"][0].keys()


def test_ask_refuses_unsupported_question(make_client):
    client = make_client(ingest_sample=True)
    body = client.post("/ask", json={"question": "How much is the annual Christmas bonus?"}).json()
    assert body["refused"] and body["answer"] == "Not found in the documents."
    assert body["citations"] == []
