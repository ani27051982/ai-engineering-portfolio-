# Unit tests for Idempotency-Key semantics: replay, body mismatch, in-progress conflicts,
# takeover after a crash, the lost-lock rollback, stored 4xx answers, released 5xx, expiry,
# the Redis fast path and twenty concurrent identical requests.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from ledger.api import create_app
from ledger.cache import RedisIdempotencyCache
from ledger.ids import TickingClock
from ledger.jsonutil import canonical_body, request_hash
from ledger.metrics import Metrics
from ledger.store.base import IdemRequest
from tests.conftest import make_runtime

BODY = {"merchant_id": "acme-books", "amount": 1_500, "currency": "USD", "customer_ref": "c-1"}


def test_missing_key_is_400(api, merchant):
    r = api.post("/v1/payments", BODY, key=False)
    assert r.status_code == 400 and r.json()["code"] == "missing_idempotency_key"


def test_key_too_long_is_400(api, merchant):
    assert api.post("/v1/payments", BODY, key="k" * 256).status_code == 400
    assert api.post("/v1/payments", BODY, key="k" * 255).status_code == 201


def test_replay_returns_the_stored_bytes(api, merchant):
    first = api.post("/v1/payments", BODY, key="order-1")
    again = api.post("/v1/payments", BODY, key="order-1")
    assert first.status_code == again.status_code == 201
    assert "Idempotent-Replayed" not in first.headers
    assert again.headers["Idempotent-Replayed"] == "true"
    assert again.content == first.content
    assert api.get("/v1/payments").json()["count"] == 1
    assert api.runtime.metrics.total("ledger_idempotent_replays_total") == 1


def test_key_order_and_whitespace_do_not_change_the_hash():
    assert canonical_body(b'{"b": 1, "a": [1, 2]}') == canonical_body(b'{"a":[1,2],"b":1}')
    assert request_hash(b"") == request_hash(b"   ")
    assert request_hash(b'{"a":1}') != request_hash(b'{"a":2}')


def test_same_key_different_body_is_422(api, merchant):
    api.post("/v1/payments", BODY, key="order-2")
    r = api.post("/v1/payments", {**BODY, "amount": 1_501}, key="order-2")
    assert r.status_code == 422 and r.json()["code"] == "idempotency_key_reused"
    assert api.get("/v1/payments").json()["count"] == 1


def test_same_key_other_path_is_422(api, merchant):
    p = api.payment(1_000)
    api.post(f"/v1/payments/{p['id']}/capture", {}, key="shared")
    assert api.post(f"/v1/payments/{p['id']}/void", {}, key="shared").status_code == 422


def test_keys_are_scoped_per_merchant(api, merchant):
    api.merchant("nimbus-cafe")
    a = api.post("/v1/payments", BODY, key="same-key")
    b = api.post("/v1/payments", {**BODY, "merchant_id": "nimbus-cafe"}, key="same-key")
    assert a.status_code == b.status_code == 201
    assert a.json()["id"] != b.json()["id"]


def test_in_progress_is_409_with_retry_after(api, merchant, runtime):
    # Simulate a first request that is still running: it holds the key IN_PROGRESS.
    raw = TestClient(create_app(runtime, start_relay=False))
    raw_body = json.dumps(BODY).encode()
    req = IdemRequest("acme-books", "slow-1", "POST", "/v1/payments", request_hash(raw_body))
    begin = runtime.store.idem_begin(req, runtime.service.clock(), 30.0, 86_400)
    assert begin.outcome == "proceed"
    r = raw.post(
        "/v1/payments", content=raw_body, headers={"Idempotency-Key": "slow-1", "Content-Type": "application/json"}
    )
    assert r.status_code == 409
    assert r.json()["code"] == "request_in_progress"
    assert r.headers["Retry-After"] == "1"


def test_takeover_after_lock_timeout(runtime, api, merchant):
    raw_body = json.dumps(BODY).encode()
    req = IdemRequest("acme-books", "crashed-1", "POST", "/v1/payments", request_hash(raw_body))
    crashed = runtime.store.idem_begin(req, runtime.service.clock(), 30.0, 86_400)
    runtime.service.clock.advance(timedelta(seconds=31))  # the first attempt died 31 s ago
    r = api.client.post(
        "/v1/payments", content=raw_body, headers={"Idempotency-Key": "crashed-1", "Content-Type": "application/json"}
    )
    assert r.status_code == 201
    # The crashed attempt waking up later cannot complete: its token was replaced.
    with pytest.raises(Exception) as exc:
        runtime.store.idem_complete(
            "acme-books", "crashed-1", crashed.lock_token, 201, "{}", "x", runtime.service.clock()
        )
    assert getattr(exc.value, "code", "") == "request_in_progress"
    assert api.post("/v1/payments", BODY, key="crashed-1").headers["Idempotent-Replayed"] == "true"


def test_lost_lock_rolls_back_the_effects(runtime, merchant):
    from ledger.idempotency import IdemTicket

    svc = runtime.service
    ticket = IdemTicket("acme-books", "ghost", "not-the-owner")
    with pytest.raises(Exception) as exc:
        svc.create_payment("acme-books", 1_000, "USD", "c", "", idem=ticket)
    assert getattr(exc.value, "code", "") == "request_in_progress"
    assert svc.list_payments()["count"] == 0
    assert svc.trial_balance()["transaction_count"] == 0
    assert runtime.store.outbox_pending() == 0


def test_client_errors_are_stored_and_replayed(api, merchant):
    p = api.payment(1_000, capture=True)
    first = api.post(f"/v1/payments/{p['id']}/capture", {}, key="cap-twice")
    again = api.post(f"/v1/payments/{p['id']}/capture", {}, key="cap-twice")
    assert first.status_code == again.status_code == 409
    assert again.headers["Idempotent-Replayed"] == "true"
    assert again.content == first.content


def test_server_errors_release_the_key(api, merchant, runtime, monkeypatch):
    calls = {"n": 0}
    real = runtime.service.processor.authorize

    def flaky(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("processor connection reset")
        return real(*args, **kwargs)

    monkeypatch.setattr(runtime.service.processor, "authorize", flaky)
    r1 = api.post("/v1/payments", BODY, key="flaky-1")
    assert r1.status_code == 500 and r1.json()["code"] == "internal_error"
    r2 = api.post("/v1/payments", BODY, key="flaky-1")
    assert r2.status_code == 201 and "Idempotent-Replayed" not in r2.headers
    assert api.get("/v1/payments").json()["count"] == 1


def test_expired_keys_can_be_reused(api, merchant, runtime):
    api.post("/v1/payments", BODY, key="old-key")
    runtime.service.clock.advance(timedelta(hours=24, seconds=1))
    r = api.post("/v1/payments", {**BODY, "amount": 2}, key="old-key")
    assert r.status_code == 201 and "Idempotent-Replayed" not in r.headers


def test_twenty_concurrent_identical_requests_make_one_payment(api, merchant, runtime):
    barrier = threading.Barrier(20)

    def send(_):
        barrier.wait()
        return api.post("/v1/payments", BODY, key="burst-1")

    with ThreadPoolExecutor(20) as pool:
        responses = list(pool.map(send, range(20)))
    codes = sorted(r.status_code for r in responses)
    created = [r for r in responses if r.status_code == 201 and "Idempotent-Replayed" not in r.headers]
    assert len(created) == 1
    assert all(c in (201, 409) for c in codes)
    replays_or_conflicts = [r for r in responses if r is not created[0]]
    assert len(replays_or_conflicts) == 19
    assert api.get("/v1/payments").json()["count"] == 1
    assert runtime.service.trial_balance()["transaction_count"] == 1


class FakeRedis:
    def __init__(self, broken: bool = False) -> None:
        self.data: dict[str, bytes] = {}
        self.broken = broken
        self.ttls: dict[str, int] = {}

    def get(self, key):
        if self.broken:
            raise ConnectionError("redis down")
        return self.data.get(key)

    def set(self, key, value, px=None):
        if self.broken:
            raise ConnectionError("redis down")
        self.data[key] = value.encode()
        self.ttls[key] = px

    def ping(self):
        if self.broken:
            raise ConnectionError("redis down")
        return True

    def close(self):
        pass


def _app_with_cache(redis_client):
    metrics = Metrics()
    cache = RedisIdempotencyCache(redis_client, "ledger-py:", metrics)
    rt = make_runtime()
    rt.executor.cache = cache
    rt.cache = cache
    # the cache computes TTLs against the wall clock, so give the executor a current clock
    rt.executor.clock = TickingClock(datetime.now(UTC))
    return TestClient(create_app(rt, start_relay=False)), rt, metrics


def test_redis_fast_path_replays_without_postgres():
    redis_client = FakeRedis()
    client, rt, metrics = _app_with_cache(redis_client)
    h = {"Idempotency-Key": "m-1"}
    client.post("/v1/merchants", json={"id": "acme-books", "name": "Acme"}, headers=h)
    first = client.post("/v1/payments", json=BODY, headers={"Idempotency-Key": "r-1"})
    assert len(redis_client.data) == 2
    assert all(0 < ttl <= 86_400_000 for ttl in redis_client.ttls.values())
    rt.store.idem.clear()  # prove the replay is served from the cache
    again = client.post("/v1/payments", json=BODY, headers={"Idempotency-Key": "r-1"})
    assert again.content == first.content and again.headers["Idempotent-Replayed"] == "true"
    assert rt.metrics.get("ledger_idempotent_replays_total", source="redis") == 1
    bad = client.post("/v1/payments", json={**BODY, "amount": 9}, headers={"Idempotency-Key": "r-1"})
    assert bad.status_code == 422


def test_redis_outage_falls_back_to_the_store():
    client, rt, metrics = _app_with_cache(FakeRedis(broken=True))
    client.post("/v1/merchants", json={"id": "acme-books", "name": "Acme"}, headers={"Idempotency-Key": "m"})
    first = client.post("/v1/payments", json=BODY, headers={"Idempotency-Key": "r-2"})
    again = client.post("/v1/payments", json=BODY, headers={"Idempotency-Key": "r-2"})
    assert first.status_code == 201 and again.headers["Idempotent-Replayed"] == "true"
    assert metrics.total("ledger_redis_errors_total") >= 2
    assert client.get("/readyz").json()["checks"]["redis"].startswith("degraded")
