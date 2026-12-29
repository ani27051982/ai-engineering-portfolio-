# Author: Animesh Kumar Dubey

"""What the API does before it reads a request body, and when the database or a model is away.

The first tests call the app as an ASGI server does, to see how much of a body it asks for."""

import asyncio
import json
import sqlite3
from types import SimpleNamespace

import httpx
import pytest
from fastapi.testclient import TestClient

from docqa.answer import LLMAnswerer
from docqa.api import create_app
from docqa.cache import RedisCache
from docqa.embeddings import EmbeddingError
from docqa.llm import OpenAIChat
from docqa.service import DocQA
from tests.conftest import API_KEY, OtherEmbedder, make_settings
from tests.test_offline_paths import DictRedis

KEY = {"X-API-Key": API_KEY}
QUESTION = {"question": "How many days of annual leave do full-time employees get?"}
CHUNK = 64 * 1024


def send(app, path: str, size: int, headers: dict[str, str], declare: bool = True):
    """POST ``size`` bytes in chunks of 64 KB; returns the status and the bytes asked for."""
    left, taken, answer = size, 0, {}
    raw = [(k.lower().encode(), v.encode()) for k, v in headers.items()]
    if declare:
        raw.append((b"content-length", str(size).encode()))

    async def receive():
        nonlocal left, taken
        part = min(CHUNK, left)
        left, taken = left - part, taken + part
        return {"type": "http.request", "body": b"x" * part, "more_body": left > 0}

    async def respond(message):
        if message["type"] == "http.response.start":
            answer.update(status=message["status"], headers=dict(message["headers"]))

    scope = {"type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "POST",
             "scheme": "http", "path": path, "raw_path": path.encode(), "root_path": "",
             "query_string": b"", "headers": raw, "client": ("test", 1), "server": ("test", 80),
             "state": {}}
    asyncio.run(app(scope, receive, respond))
    return answer["status"], taken


FORM = {"Content-Type": "multipart/form-data; boundary=b"}


@pytest.mark.parametrize("path", ["/documents", "/documents/"])
def test_an_upload_without_a_valid_key_is_refused_unread(make_client, path):
    app = make_client().app
    assert send(app, path, 25 * 2**20, FORM) == (401, 0)
    assert send(app, path, 2**20, {**FORM, "X-API-Key": "wrong"}) == (401, 0)
    assert send(make_client(api_key=None).app, path, 2**20, FORM) == (503, 0)


def test_an_upload_over_the_limit_is_refused_by_its_length_or_as_it_arrives(make_client):
    app = make_client(max_upload_mb=1.0).app
    headers = {**FORM, **KEY}
    assert send(app, "/documents", 25 * 2**20, headers) == (413, 0)
    status, taken = send(app, "/documents", 25 * 2**20, headers, declare=False)
    assert status == 413 and taken <= 2 * 2**20 + 2 * CHUNK  # 1 MB file, 1 MB form overhead


@pytest.mark.parametrize("path", ["/ask", "/search"])
def test_a_large_json_body_is_refused(make_client, path):
    app = make_client().app
    headers = {"Content-Type": "application/json"}
    assert send(app, path, 2**20, headers) == (413, 0)
    status, taken = send(app, path, 2**20, headers, declare=False)
    assert status == 413 and taken <= 3 * CHUNK


def test_the_longest_question_and_a_full_size_file_still_pass(make_client):
    client = make_client(max_upload_mb=1.0)
    question = json.dumps({"question": "\U0001f600" * 2000})  # 24 KB: every character escaped
    assert client.post("/ask", content=question,
                       headers={"Content-Type": "application/json"}).status_code == 200
    data = b"A sentence. " * 87381  # 4 bytes less than 1 MB
    assert client.post("/documents", files={"file": ("a.txt", data)}, headers=KEY
                       ).status_code == 201
    too_large = client.post("/documents", files={"file": ("a.txt", data + b"12345")}, headers=KEY)
    assert too_large.status_code == 413 and too_large.json()["detail"] == "file larger than 1 MB"


@pytest.mark.parametrize("name", ["n" * 260 + ".txt", "a%00.txt"])
def test_a_file_name_that_cannot_be_stored_is_refused(make_client, name):
    response = make_client().post("/documents", files={"file": (name, b"Some text.")}, headers=KEY)
    if "%00" in name:  # not a NUL, only looks like one
        assert response.status_code == 201
    else:
        assert response.status_code == 422 and "255" in response.json()["detail"]


def test_every_upload_answer_carries_the_rate_limit_headers(make_client, monkeypatch):
    # one moment, so that the fixed window cannot end between two uploads
    monkeypatch.setattr("docqa.cache.time", SimpleNamespace(time=lambda: 1000.0))
    client = make_client(cache=RedisCache(DictRedis(), prefix="t:"), upload_rate_limit=4)

    def upload(name, data):
        return client.post("/documents", files={"file": (name, data)}, headers=KEY)

    responses = [upload("a.txt", b"Some text."), upload("a.csv", b"1,2"), upload("a.pdf", b"x"),
                 upload("b.txt", b""), upload("c.txt", b"One too many.")]
    assert [r.status_code for r in responses] == [201, 415, 422, 422, 429]
    assert [r.headers["X-RateLimit-Remaining"] for r in responses] == ["3", "2", "1", "0", "0"]
    assert {r.headers["X-RateLimit-Limit"] for r in responses} == {"4"}
    assert 1 <= int(responses[-1].headers["Retry-After"]) <= 60
    assert "X-RateLimit-Limit" not in client.post("/ask", json=QUESTION).headers


# outages ------------------------------------------------------------------------------------

def quiet_client(settings, qa) -> TestClient:
    return TestClient(create_app(settings, qa), raise_server_exceptions=False)


def _timeout(request):
    raise httpx.ReadTimeout("timed out", request=request)


SECRET = "Incorrect API key provided: sk-proj-abcd***wxyz."


@pytest.mark.parametrize("handler", [
    _timeout, lambda request: httpx.Response(401, json={"error": {"message": SECRET}})],
    ids=["timeout", "401"])
def test_a_model_outage_is_a_503_without_the_providers_text(sample_qa, handler, caplog):
    chat = OpenAIChat("k", client=httpx.Client(transport=httpx.MockTransport(handler)))
    qa = DocQA(sample_qa.settings, store=sample_qa.store, embedder=sample_qa.embedder,
               answerer=LLMAnswerer(chat))
    response = quiet_client(qa.settings, qa).post("/ask", json=QUESTION)
    assert response.status_code == 503 and "answer model" in response.json()["detail"]
    assert "sk-proj" not in response.text and "Not found" not in response.text
    assert response.headers["Retry-After"]
    if handler is not _timeout:
        assert SECRET in caplog.text  # the operator finds it in the log


def test_an_embedding_outage_is_a_503(make_client, monkeypatch):
    client = make_client(ingest_sample=True)
    client = TestClient(client.app, raise_server_exceptions=False)

    def down(self, texts):
        raise EmbeddingError("OpenAI returned HTTP 500: details")

    monkeypatch.setattr("docqa.embeddings.HashingEmbedder.embed", down)
    for response in (client.post("/ask", json=QUESTION),
                     client.post("/search", json={"query": "leave", "mode": "vector"}),
                     client.post("/documents", files={"file": ("a.txt", b"Text.")}, headers=KEY)):
        assert response.status_code == 503 and "details" not in response.text


@pytest.mark.parametrize("error, status", [
    (sqlite3.OperationalError("database is locked"), 503),
    (sqlite3.IntegrityError("CHECK constraint failed"), 500)])
def test_a_database_outage_is_a_503_and_a_bug_a_500(tmp_path, monkeypatch, error, status):
    settings = make_settings(tmp_path)
    qa = DocQA(settings)
    client = quiet_client(settings, qa)

    def fail():
        raise error

    monkeypatch.setattr(qa.store, "counts", fail)
    response = client.get("/health")
    assert response.status_code == status and str(error) not in response.text
    assert client.get("/livez").status_code == 200


def test_the_api_says_so_when_the_corpus_was_re_embedded_by_another_process(tmp_path):
    settings = make_settings(tmp_path)
    qa = DocQA(settings)
    qa.ingest_bytes(b"The office opens at seven.", "office.txt")
    client = quiet_client(settings, qa)
    DocQA(settings, embedder=OtherEmbedder()).close()
    response = client.post("/ask", json={"question": "When does the office open?"})
    assert response.status_code == 503 and "restart it" in response.json()["detail"]
