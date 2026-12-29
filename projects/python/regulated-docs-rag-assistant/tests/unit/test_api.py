# Unit tests for the HTTP API with FastAPI's TestClient: every endpoint, validation errors, the
# API key on writes, rate limiting and the request id header.
#
# Author: Animesh Kumar Dubey

import json
import threading
import time

import pytest
from fastapi.testclient import TestClient

from regrag.api import create_app
from regrag.assistant import Assistant
from regrag.cache import Cache
from regrag.store import MemoryStore

from ..conftest import offline_settings
from .test_assistant import COMPLAINTS, NOTE_DOC, BrokenQueries, _retention
from .test_cache_and_metrics import FakeRedis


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
    versions = {r["version"] for r in body["results"] if r["doc_id"] == "data-retention-policy"}
    assert versions == {"1.0"}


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


def _client(raise_errors=True, **changes):
    parts = {k: changes.pop(k) for k in ("store", "cache", "embedder", "generator") if k in changes}
    a = Assistant(offline_settings(**changes), **{"store": MemoryStore(), **parts})
    a.ingest_folder()
    return TestClient(create_app(a), raise_server_exceptions=raise_errors)


def test_a_misspelt_field_is_refused_and_a_reindex_keeps_uploads(client):
    upload = {"document": _retention("3.0", "2025-06-01", "nine"), "filename": "v3.md"}
    assert client.post("/v1/ingest", json=upload).status_code == 201
    r = client.post("/v1/ingest", json={"documnet": "x"})
    assert r.status_code == 422 and r.json()["detail"][0]["msg"] == "unknown field"
    assert client.post("/v1/ingest", json={"filename": "x.md"}).status_code == 422
    assert client.post("/v1/ingest", json={}).json()["changed"] == 0
    assert client.post("/v1/ingest").status_code == 200
    assert "nine years" in client.post("/v1/ask", json={"question": COMPLAINTS}).json()["answer"]
    # a misspelt date would silently be answered for today
    assert client.post("/v1/ask", json={"question": COMPLAINTS, "asof": "2024-06-01"}).status_code == 422
    assert client.post("/v1/search", json={"query": "refund", "asof": "2024-06-01"}).status_code == 422


def test_validation_errors_never_repeat_the_input(client):
    question = "x" * 2001 + " 4111 1111 1111 1111"
    for body in ({"question": question}, {"question": "refund", "4111 1111 1111 1111": 1},
                 {"question": "refund", "mode": "4111 1111 1111 1111"}):
        r = client.post("/v1/ask", json=body)
        assert r.status_code == 422 and "4111" not in r.text and len(r.content) < 500
    r = client.post("/v1/ask", content=b"{4111 1111", headers={"content-type": "application/json"})
    assert r.status_code == 422 and "4111" not in r.text
    # neither a line of the document nor the file name
    r = client.post("/v1/ingest", json={"document": "---\ndoc_id: a\n4111 1111 1111 1111\n---\n## 1 A\n\nx\n",
                                        "filename": "4111-1111-1111-1111.md"})
    assert r.status_code == 400 and "4111" not in r.text and "line 3" in r.text


def test_unstorable_text_and_impossible_dates_are_client_errors(client):
    for path, body in [("/v1/ask", b'{"question": "complaint\\u0000files"}'),
                       ("/v1/ask", b'{"question": "complaint \\ud83d files"}'),
                       ("/v1/search", b'{"query": "complaint\\u0000files"}'),
                       ("/v1/ingest", b'{"document": "a\\u0000b"}'),
                       ("/v1/ask", b'{"question": "refund", "as_of": "0001-01-01"}'),
                       ("/v1/ask", b'{"question": "refund", "as_of": "10000-01-01"}')]:
        r = client.post(path, content=body, headers={"content-type": "application/json"})
        assert r.status_code in (400, 422) and "detail" in r.json(), body
    assert client.get("/v1/documents?as_of=1200-01-01").status_code == 400
    assert client.get("/v1/audit/%00").status_code == 404


def test_a_body_above_one_megabyte_is_refused(client):
    r = client.post("/v1/ask", json={"question": "x" * 2_000_000})
    assert r.status_code == 413 and r.json() == {"detail": "the request body is above 1048576 bytes"}
    # chunked: no Content-Length, so the bytes are counted as they arrive
    sent = []

    def chunks():
        for _ in range(200):
            sent.append(1)
            yield b"x" * 65536

    assert client.post("/v1/ask", content=chunks()).status_code == 413
    text = client.get("/metrics").text
    assert 'regrag_http_requests_total{method="POST",path="unmatched",status="413"} 2' in text
    ok = client.post("/v1/ask", headers={"content-type": "application/json"},
                     content=(c for c in [b'{"question": ', b'"How often are critical vendors reviewed?"}']))
    assert ok.status_code == 200


def test_audit_reads_need_the_key_when_one_is_set():
    with _client(api_keys=("secret-key",)) as c:
        rid = c.post("/v1/ask", json={"question": COMPLAINTS}).json()["request_id"]
        for path in ("/v1/audit", f"/v1/audit/{rid}"):
            assert c.get(path).status_code == 401
            # a key that is not ASCII is a wrong key, not a 500
            assert c.get(path, headers={"X-API-Key": "\u00e9".encode("latin-1")}).status_code == 401
            assert c.get(path, headers={"X-API-Key": "secret-key"}).status_code == 200


def test_the_rate_limit_counts_valid_keys_and_otherwise_the_address():
    keys = ("client-key-one", "client-key-two")  # the same first eight characters
    with _client(api_keys=keys, ask_rate_limit=2) as c:
        def ask(key):
            return c.post("/v1/ask", json={"question": COMPLAINTS}, headers={"X-API-Key": key}).status_code

        assert [ask(f"made-up-{n}") for n in range(3)] == [200, 200, 429]
        assert [ask(keys[0]) for _ in range(3)] == [200, 200, 429] and ask(keys[1]) == 200


def test_redis_is_reported_but_never_decides_readiness():
    with _client(cache=Cache(FakeRedis(fail=True))) as c:
        r = c.get("/readyz")
        assert r.status_code == 200
        assert r.json() == {"ready": True, "checks": {"index": True, "store": True, "redis": False}}


def test_the_probes_answer_while_every_worker_thread_waits():
    release = threading.Event()

    class Waits:
        name = "waits"

        def generate(self, question, hits, idf):
            release.wait(20)
            raise RuntimeError("released")

    with _client(raise_errors=False, generator=Waits(), ask_rate_limit=0) as c:
        asks = [threading.Thread(target=c.post, args=("/v1/ask",), kwargs={"json": {"question": COMPLAINTS}})
                for _ in range(45)]
        for t in asks:
            t.start()
        time.sleep(0.5)
        try:
            t0 = time.monotonic()
            answers = []
            probe = threading.Thread(target=lambda: answers.extend(
                c.get(path).status_code for path in ("/healthz", "/readyz", "/metrics")), daemon=True)
            probe.start()
            probe.join(3)
            assert answers == [200, 200, 200] and time.monotonic() - t0 < 3
        finally:
            release.set()
            for t in asks:
                t.join()


def test_failures_have_one_shape_and_are_counted():
    import psycopg

    class Down(MemoryStore):
        error: Exception | None = None

        def record_answer(self, audit, event):
            if self.error:
                raise self.error
            super().record_answer(audit, event)

    store = Down()
    cases = [(psycopg.OperationalError("secret host"), 503, "the database could not be reached"),
             (psycopg.DataError("secret row"), 500, "internal error"),
             (ZeroDivisionError("secret"), 500, "internal error")]
    with _client(raise_errors=False, store=store) as c:
        for error, status, detail in cases:
            store.error = error
            r = c.post("/v1/ask", json={"question": COMPLAINTS})
            assert (r.status_code, r.json()) == (status, {"detail": detail})
        text = c.get("/metrics").text
        assert 'path="/v1/ask",status="500"} 2' in text and 'path="/v1/ask",status="503"} 1' in text


def test_dense_mode_without_embeddings_is_unavailable():
    with _client(embedder=BrokenQueries()) as c:
        body = {"query": "chargeback time limit", "mode": "dense"}
        assert c.post("/v1/search", json=body).status_code == 503
        assert c.post("/v1/ask", json={"question": COMPLAINTS, "mode": "dense"}).status_code == 503
        r = c.post("/v1/ask", json={"question": COMPLAINTS}).json()
        assert not r["refused"] and "keywords only" in r["ranking_note"]


def test_an_embedder_conflict_is_409(client, fresh_assistant):
    fresh_assistant.store._embedder = "someone-else"
    assert client.post("/v1/ingest", json={"document": NOTE_DOC}).status_code == 409


@pytest.mark.parametrize("given, kept", [("order-42_a.b", True), ("x" * 65, False), ("a b", False), ("a\"b", False)])
def test_the_callers_request_id_is_only_a_correlation_value(client, caplog, given, kept):
    from regrag import logs

    caplog.set_level("INFO", logger="regrag")
    lines = []

    class Keep(__import__("logging").Handler):
        def emit(self, record):
            lines.append(json.loads(logs.JsonFormatter().format(record)))

    handler = Keep()
    log = __import__("logging").getLogger("regrag.assistant")
    log.addHandler(handler)
    try:
        r = client.post("/v1/ask", json={"question": COMPLAINTS}, headers={"x-request-id": given})
    finally:
        log.removeHandler(handler)
    body = r.json()
    assert body["request_id"] != given and r.headers["x-request-id"] == body["request_id"]
    (line,) = [x for x in lines if x["msg"] == "question answered"]
    assert line["request_id"] == body["request_id"]
    assert line.get("correlation_id") == (given if kept else None)
    assert (client.get("/healthz", headers={"x-request-id": given}).headers["x-request-id"] == given) is kept


def test_unknown_methods_share_one_series(client):
    client.request("MADEUP1", "/healthz")
    client.request("MADEUP2", "/healthz")
    assert "MADEUP" not in client.get("/metrics").text
