# Unit tests for what the API does with oversized bodies and unusable input, and when a
# backing service is slow or down: body limits, health checks, error bodies, Kafka at start.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import asyncio
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient

from ledger.api import MAX_CSV_BYTES, build_runtime, create_app
from ledger.config import Settings
from ledger.events import kafka as kafka_mod
from ledger.store.memory import MemoryStore
from tests.kafka_fakes import FakeProducer

PART_HEADER = b'--b\r\nContent-Disposition: form-data; name="file"; filename="day.csv"\r\n\r\n'


def send_chunks(app, path, content_type, chunk, total, headers=()):
    """POST ``total`` chunks straight into the ASGI app; returns (status, body, chunks read)."""
    read, sent = 0, []

    async def receive():
        nonlocal read
        read += 1
        body = PART_HEADER + chunk if read == 1 and b"multipart" in content_type else chunk
        return {"type": "http.request", "body": body, "more_body": read < total}

    async def send(message):
        sent.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": [(b"content-type", content_type), (b"idempotency-key", b"big-1"), *headers],
        "client": ("test", 1),
        "server": ("test", 80),
    }
    asyncio.run(app(scope, receive, send))
    body = b"".join(m.get("body", b"") for m in sent if m["type"] == "http.response.body")
    return sent[0]["status"], json.loads(body), read


@pytest.mark.parametrize(
    ("path", "content_type", "chunk", "total", "allowed"),
    [
        ("/v1/payments", b"application/json", b" " * 16_384, 128, 5),
        ("/v1/reconciliations", b"text/csv", b"x" * 1_048_576, 30, 11),
        ("/v1/reconciliations", b"multipart/form-data; boundary=b", b"x" * 1_048_576, 30, 11),
    ],
)
def test_a_body_over_the_limit_is_refused_while_it_arrives(runtime, path, content_type, chunk, total, allowed):
    status, body, read = send_chunks(create_app(runtime, start_relay=False), path, content_type, chunk, total)
    assert read <= allowed  # not the whole body
    assert status == 413 and body["code"] == "payload_too_large"
    assert body["request_id"]


def test_a_declared_length_over_the_limit_is_refused_before_the_first_byte(runtime):
    app = create_app(runtime, start_relay=False)
    length = [(b"content-length", b"500000000")]
    status, _, read = send_chunks(app, "/v1/reconciliations", b"text/csv", b"x", 3, headers=length)
    assert status == 413 and read == 0


def test_a_settlement_file_of_exactly_the_limit_is_read(api):
    over = api.post(
        "/v1/reconciliations", content=b"x" * (MAX_CSV_BYTES + 1), headers={"Content-Type": "text/csv"}, key="over"
    )
    at = api.post("/v1/reconciliations", content=b"x" * MAX_CSV_BYTES, headers={"Content-Type": "text/csv"}, key="at")
    assert over.status_code == 413
    assert at.status_code == 400 and at.json()["code"] == "invalid_settlement_file"


@pytest.mark.parametrize("raw", [b"[" * 60_000, b"1" * 5_000])
def test_a_settlement_file_that_looks_like_strange_json_is_400(api, raw):
    # The request hash tries to read every body as JSON; these two made it fail with a 500.
    r = api.post("/v1/reconciliations", content=raw, headers={"Content-Type": "text/csv"})
    assert r.status_code == 400 and r.json()["code"] == "invalid_settlement_file"


@pytest.mark.parametrize(
    ("path", "body"),
    [
        ("/v1/merchants", {"id": "nul-shop", "name": "a\x00b"}),
        ("/v1/payments", {"merchant_id": "acme-books", "amount": 1, "currency": "USD", "customer_ref": "a\x00b"}),
        ("/v1/payments", {"merchant_id": "acme-books", "amount": 1, "currency": "USD", "description": "\x00"}),
        ("/v1/payments/00000000-0000-4000-8000-000000000000/refunds", {"amount": 1, "reason": "a\x00"}),
    ],
)
def test_a_nul_character_in_a_text_is_400(api, merchant, path, body):
    r = api.post(path, body)
    assert r.status_code == 400 and "NUL" in r.json()["errors"][0]["message"]


def test_a_nul_character_in_an_id_is_refused(api, merchant):
    assert api.get("/v1/accounts/a%00b").json()["code"] == "not_found"
    r = api.post("/v1/payments/a%00b/void")
    assert r.status_code == 404 and r.headers["content-type"] == "application/problem+json"
    assert api.get("/v1/payments", merchant_id="a\x00b").status_code == 400


def test_a_bad_query_parameter_is_a_problem_response(api):
    r = api.client.get("/v1/payments?limit=abc")
    assert r.status_code == 400 and r.headers["content-type"] == "application/problem+json"
    assert r.json()["code"] == "validation_error" and r.json()["errors"][0]["field"] == "limit"


def test_an_unexpected_error_carries_the_request_id(api, merchant, runtime, monkeypatch, caplog):
    def broken(*args):
        raise RuntimeError("processor bug")

    monkeypatch.setattr(runtime.service.processor, "authorize", broken)
    body = {"merchant_id": "acme-books", "amount": 1, "currency": "USD"}
    r = api.post("/v1/payments", body, headers={"X-Request-ID": "trace-me"})
    assert r.status_code == 500 and r.json()["request_id"] == "trace-me"
    assert r.headers["X-Request-ID"] == "trace-me"
    assert "processor bug" in caplog.text


def test_readiness_does_not_wait_for_a_silent_redis(runtime):
    class SilentRedis:
        def ping(self):
            time.sleep(1.0)
            raise TimeoutError("no answer")

        def close(self):
            pass

    runtime.cache = SilentRedis()
    with TestClient(create_app(runtime, start_relay=False)) as client:
        start = time.perf_counter()
        r = client.get("/readyz")
        took = time.perf_counter() - start
    assert r.status_code == 200 and r.json()["checks"]["redis"].startswith("degraded")
    assert took < 0.8, f"readyz took {took:.2f} s"


def test_health_checks_answer_while_every_worker_thread_waits(runtime, monkeypatch):
    release = threading.Event()
    monkeypatch.setattr(runtime.service, "list_payments", lambda *a: release.wait(20) and {"items": []})
    with TestClient(create_app(runtime, start_relay=False)) as client, ThreadPoolExecutor(60) as pool:
        stuck = [pool.submit(client.get, "/v1/payments") for _ in range(45)]
        time.sleep(0.5)
        try:
            for path in ("/healthz", "/readyz"):
                assert pool.submit(client.get, path).result(timeout=3).status_code == 200
        finally:
            release.set()
        assert all(f.result().status_code == 200 for f in stuck)


def test_the_api_starts_without_kafka_and_the_relay_creates_the_topics_later(monkeypatch):
    calls, producer = [], FakeProducer()

    def ensure(settings):
        calls.append(1)
        if len(calls) < 3:
            raise RuntimeError("no brokers")

    monkeypatch.setattr(kafka_mod, "ensure_topics", ensure)
    monkeypatch.setattr(kafka_mod, "make_producer", lambda settings, role: producer)
    settings = Settings(kafka_bootstrap_servers="b:9092", kafka_create_topics=True, outbox_relay_enabled=False)
    rt = build_runtime(settings, store=MemoryStore())
    rt.service.create_merchant("acme-books", "Acme", None, None)
    rt.service.create_payment("acme-books", 100, "USD", "c", "")
    assert rt.relay.run_once() == (0, 1) and rt.store.outbox_pending() == 2  # still no Kafka
    assert rt.relay.run_once() == (2, 0)
    assert len(calls) == 3 and len(producer.on(settings.topic_payment_events)) == 2
