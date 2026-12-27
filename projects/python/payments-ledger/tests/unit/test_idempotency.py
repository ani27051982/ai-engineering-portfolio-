# Unit tests for Idempotency-Key semantics: replay, body mismatch, in-progress conflicts,
# takeover after a crash, the lost-lock rollback, stored 4xx answers, released 5xx, expiry,
# the lock renewal of running requests, the Redis fast path and its outages, and twenty
# concurrent identical requests.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from ledger.api import create_app
from ledger.cache import RedisIdempotencyCache
from ledger.errors import ProblemError
from ledger.idempotency import IdempotencyExecutor
from ledger.ids import TickingClock, utc_now
from ledger.jsonutil import canonical_body, request_hash
from ledger.metrics import Metrics
from ledger.store.base import IdemRequest
from ledger.store.memory import MemoryStore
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


def test_a_merchant_called_platform_has_its_own_keys(api):
    api.merchant("platform")
    account = {"code": "expense:x", "type": "EXPENSE", "currency": "USD"}
    assert api.post("/v1/accounts", account, key="k1").status_code == 201
    assert api.post("/v1/payments", {**BODY, "merchant_id": "platform"}, key="k1").status_code == 201
    # and nobody can reach the platform's keys by sending its scope as a merchant id
    assert api.post("/v1/payments", {**BODY, "merchant_id": "@platform"}, key="k1").status_code == 404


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
    assert exc.value.headers["Retry-After"] == "1"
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


def _execute(executor, run, key="slow-1"):
    return executor.execute(
        scope="s", key=key, method="POST", path="/p", raw_body=b"{}", run=run, problem_body=lambda e: e.body()
    )


def test_a_running_request_is_never_taken_over():
    class FlakyRenewal(MemoryStore):
        renewals = 0

        def idem_renew(self, held, now):
            self.renewals += 1
            if self.renewals == 1:
                raise ConnectionError("one failed renewal does no harm")
            super().idem_renew(held, now)

    store = FlakyRenewal()
    executor = IdempotencyExecutor(store, Metrics(), utc_now, lock_timeout_s=0.6, ttl_s=60)
    started, finish = threading.Event(), threading.Event()

    def slow(ticket):
        started.set()
        finish.wait(10)
        store.idem_complete("s", "slow-1", ticket.lock_token, 201, "{}", "application/json", utc_now())
        return 201, {}

    with ThreadPoolExecutor(1) as pool:
        first = pool.submit(_execute, executor, slow)
        started.wait(5)
        time.sleep(1.5)  # more than twice the lock timeout
        try:
            with pytest.raises(ProblemError) as exc:
                _execute(executor, lambda ticket: pytest.fail("ran a second time"))
            assert exc.value.code == "request_in_progress"
        finally:
            finish.set()
        assert first.result(5).status == 201
    assert _execute(executor, slow).replayed
    time.sleep(0.5)
    assert executor.heartbeat._thread is None  # nothing is running: the heartbeat has ended


def test_a_request_that_hangs_loses_its_key_in_the_end(monkeypatch):
    # Its database connection died silently, for example. The process lives and renews the
    # key, but not for ever: a retry gets it, and the first request can no longer commit.
    monkeypatch.setattr("ledger.idempotency.RENEW_FOR_TIMEOUTS", 3, raising=False)
    store = MemoryStore()
    executor = IdempotencyExecutor(store, Metrics(), utc_now, lock_timeout_s=0.3, ttl_s=60)
    started, wake = threading.Event(), threading.Event()

    def complete(ticket):
        store.idem_complete("s", "slow-1", ticket.lock_token, 201, "{}", "application/json", utc_now())
        return 201, {}

    def hangs(ticket):
        started.set()
        wake.wait(20)
        return complete(ticket)

    with ThreadPoolExecutor(1) as pool:
        first = pool.submit(_execute, executor, hangs)
        started.wait(5)
        try:
            time.sleep(0.6)  # two timeouts: still renewed
            with pytest.raises(ProblemError, match="still running"):
                _execute(executor, complete)
            time.sleep(1.4)
            assert _execute(executor, complete).status == 201
        finally:
            wake.set()
        with pytest.raises(ProblemError, match="taken over by a newer attempt"):
            first.result(5)
    assert executor.heartbeat._running == {}


def test_a_heartbeat_that_cannot_start_is_started_by_the_next_request(monkeypatch):
    executor = IdempotencyExecutor(MemoryStore(), Metrics(), utc_now, lock_timeout_s=0.3, ttl_s=60)
    real, failures = threading.Thread.start, []

    def start(self):
        if self.name == "idempotency-heartbeat" and not failures:
            failures.append(self)
            raise RuntimeError("can't start new thread")
        real(self)

    monkeypatch.setattr(threading.Thread, "start", start)

    def run(ticket):
        executor.store.idem_complete("s", ticket.key, ticket.lock_token, 201, "{}", "application/json", utc_now())
        return 201, {}

    def next_run(ticket):
        assert executor.heartbeat._thread.is_alive()
        return run(ticket)

    assert _execute(executor, run, key="a").status == 201  # served without a heartbeat
    assert failures and executor.heartbeat._running == {}
    assert _execute(executor, next_run, key="b").status == 201


def test_a_failed_release_does_not_hide_the_first_error():
    class Gone(MemoryStore):
        def idem_release(self, scope, key, lock_token):
            raise ConnectionError("database gone")

    def run(ticket):
        raise RuntimeError("the first error")

    with pytest.raises(RuntimeError, match="the first error"):
        _execute(IdempotencyExecutor(Gone(), Metrics(), utc_now, 30.0, 60), run)


class FakeRedis:
    calls = 0

    def __init__(self, broken: bool = False) -> None:
        self.data: dict[str, bytes] = {}
        self.broken = broken
        self.ttls: dict[str, int] = {}

    def get(self, key):
        self.calls += 1
        if self.broken:
            raise ConnectionError("redis down")
        return self.data.get(key)

    def set(self, key, value, px=None):
        self.calls += 1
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


def test_redis_is_left_alone_for_a_while_after_a_failure(monkeypatch):
    from ledger import cache as cache_mod

    redis_client = FakeRedis(broken=True)
    client, rt, metrics = _app_with_cache(redis_client)
    now = [1_000.0]
    monkeypatch.setattr(cache_mod.time, "monotonic", lambda: now[0])
    for n in range(3):
        client.post("/v1/merchants", json={"id": f"shop-{n}", "name": "x"}, headers={"Idempotency-Key": f"m-{n}"})
    assert redis_client.calls == 1  # one slow call, then none
    assert metrics.total("ledger_redis_errors_total") == 6
    redis_client.broken = False
    now[0] += cache_mod.PAUSE_S
    client.post("/v1/merchants", json={"id": "shop-9", "name": "x"}, headers={"Idempotency-Key": "m-9"})
    assert redis_client.calls == 3 and len(redis_client.data) == 1


def test_a_cached_response_expires_with_its_row():
    redis_client = FakeRedis()
    client, rt, _ = _app_with_cache(redis_client)
    client.post("/v1/merchants", json={"id": "acme-books", "name": "Acme"}, headers={"Idempotency-Key": "m"})
    raw = json.dumps(BODY).encode()
    req = IdemRequest("acme-books", "old-1", "POST", "/v1/payments", request_hash(raw))
    rt.store.idem_begin(req, datetime.now(UTC) - timedelta(hours=1), 30.0, 86_400)  # died an hour ago
    redis_client.ttls.clear()
    r = client.post("/v1/payments", content=raw, headers={"Idempotency-Key": "old-1"})
    assert r.status_code == 201
    (ttl_ms,) = redis_client.ttls.values()
    assert ttl_ms <= 23 * 3_600_000
