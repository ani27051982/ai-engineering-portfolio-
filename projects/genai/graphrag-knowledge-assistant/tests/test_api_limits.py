# Tests for the edges of the HTTP API: rate limit subjects, body size, odd input, a store or a
# model provider that is away, and which answers the cache may serve.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json

import psycopg
import pytest
from fastapi.testclient import TestClient

from graphrag_kb.api import MAX_BODY_BYTES, create_app
from graphrag_kb.cache import MemoryCache
from graphrag_kb.chunking import make_document
from graphrag_kb.llm.base import LLMError, LLMReplyError
from graphrag_kb.runtime import build_runtime
from graphrag_kb.store.memory import MemoryStore

from .conftest import API_KEY, corpus_docs, offline_settings

HEADERS = {"X-API-Key": API_KEY}
QUESTION = {"question": "Who leads the Payments team?"}


def client_for(rt) -> TestClient:
    return TestClient(create_app(rt), raise_server_exceptions=False)


def test_an_invalid_key_has_no_counter_of_its_own(make_client):
    client = make_client(rate_limit_per_minute=2)
    codes = [client.post("/query", json=QUESTION, headers={"X-API-Key": f"junk{i}"}).status_code for i in range(5)]
    assert codes == [200, 200, 429, 429, 429]
    assert client.post("/query", json=QUESTION, headers=HEADERS).status_code == 200  # a valid key has one


@pytest.mark.parametrize("path", ["/query", "/documents", "/index"])
def test_an_oversized_body_is_refused_before_it_is_parsed(make_client, path):
    client = make_client(index=False)
    r = client.post(path, content=b'{"question": "' + b"x" * MAX_BODY_BYTES + b'"}')
    assert r.status_code == 413 and len(r.content) < 1000


def test_an_oversized_body_without_a_length_is_refused(make_client):
    client = make_client(index=False)
    sent = {"chunks": 0}

    def body():
        for _ in range(100):
            sent["chunks"] += 1
            yield b"x" * 100_000

    assert client.post("/query", content=body()).status_code == 413


def test_the_longest_document_fits(make_client):
    client = make_client(index=False)
    body = {"content": "\U0001f600" * 500_000, "doc_id": "x", "source": "\U0001f600" * 200}
    # as UTF-8, and with every character escaped, as json.dumps writes it by default
    for sent in (json.dumps(body, ensure_ascii=False).encode(), json.dumps(body).encode()):
        r = client.post("/documents", content=sent, headers={"Content-Type": "application/json"})
        assert r.status_code == 401  # it was read and parsed; only the key is missing


def test_a_validation_error_does_not_repeat_the_input(make_client):
    r = make_client(index=False).post("/query", json={"question": "x" * 1_000_000})
    assert r.status_code == 422 and len(r.content) < 1000
    assert r.json()["detail"][0]["loc"] == ["body", "question"]


def test_odd_input_is_refused_not_a_500(make_client):
    client = make_client()
    assert client.post("/index", json={}, headers={"X-API-Key": "schl\u00fcssel".encode("latin-1")}).status_code == 401
    assert client.get("/communities?level=99999999999").status_code == 422
    nul = {"content": "# T\n\nA \x00 sentence.\n", "doc_id": "nul"}
    assert client.post("/documents", json=nul, headers=HEADERS).status_code == 422
    assert client.get("/entities/%00").status_code == 404


class AwayStore(MemoryStore):
    def ping(self) -> bool:
        return False

    def graph_revision(self) -> int:
        raise psycopg.OperationalError("connection refused")

    revision_key = graph_revision


def test_readiness_is_503_when_the_store_is_away():
    rt = build_runtime(offline_settings(), store=AwayStore(), cache=MemoryCache())
    r = client_for(rt).get("/readyz")
    assert r.status_code == 503
    body = r.json()
    assert body["ready"] is False and body["checks"]["store"] is False and body["graph_revision"] is None


def test_readiness_when_the_schema_is_missing(fresh_runtime):
    rt = fresh_runtime()

    def undefined():
        raise psycopg.errors.UndefinedTable("relation graph_meta does not exist")

    rt.store.graph_revision = undefined
    r = client_for(rt).get("/readyz")
    assert r.status_code == 503 and r.json()["checks"]["store"] is False


def test_a_store_that_is_away_is_503_and_a_failing_model_is_502(fresh_runtime):
    away = build_runtime(offline_settings(), store=AwayStore(), cache=MemoryCache())
    r = client_for(away).post("/query", json=QUESTION)
    assert r.status_code == 503 and r.headers["Retry-After"] == "5" and "refused" not in r.text
    rt = fresh_runtime()
    for error in (LLMError("HTTP 503: secret detail", transient=True), LLMReplyError("stop_reason refusal")):

        def fail(*args, error=error):
            raise error

        rt.engine.query = fail
        r = client_for(rt).post("/query", json=QUESTION)
        assert r.status_code == 502 and "secret" not in r.text


def test_a_database_error_that_is_no_outage_stays_a_500(fresh_runtime):
    rt = fresh_runtime()

    def fail(*args):
        raise psycopg.errors.SyntaxError("syntax error")

    rt.engine.query = fail
    assert client_for(rt).post("/query", json=QUESTION).status_code == 500


def test_two_stores_behind_one_cache_do_not_share_answers():
    cache = MemoryCache()
    first = build_runtime(offline_settings(), store=MemoryStore(), cache=cache)
    first.indexer.index(corpus_docs())
    second = build_runtime(offline_settings(), store=MemoryStore(), cache=cache)
    second.indexer.index([make_document(d.content.replace("Dana Whitlock", "Sam Porter")) for d in corpus_docs()])
    assert "Dana Whitlock" in client_for(first).post("/query", json=QUESTION).json()["answer"]
    r = client_for(second).post("/query", json=QUESTION)
    assert r.headers["X-Cache"] == "miss" and "Sam Porter" in r.json()["answer"]


def test_a_setting_that_changes_answers_changes_the_cache_key(indexed):
    cache = MemoryCache()
    lax = build_runtime(offline_settings(), store=indexed.store, cache=cache)
    strict = build_runtime(offline_settings(min_support=0.99), store=indexed.store, cache=cache)
    body = {"question": "Who leads the marvellous Payments team?"}
    assert client_for(lax).post("/query", json=body).json()["refused"] is False
    r = client_for(strict).post("/query", json=body)
    assert r.headers["X-Cache"] == "miss" and r.json()["refused"] is True
