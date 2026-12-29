# Author: Animesh Kumar Dubey

"""Two gateway instances sharing Redis router state and the Postgres registry and log
(Kafka off: each gateway writes the log through its background DirectWriter)."""

from __future__ import annotations

import time

import pytest
import redis
from fastapi.testclient import TestClient

from app.main import create_app
from tests.conftest import INTEGRATION_ENV, MODEL_NAME

pytestmark = [pytest.mark.postgres, pytest.mark.redis]


def _wait(predicate, timeout_s: float = 3.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return False


@pytest.fixture
def gateways(pg_url, pg_registry, redis_prefix, make_settings):
    apps = []
    for replica in ("gw-a", "gw-b"):
        settings = make_settings(
            replica,
            database_url=pg_url,
            redis_url=INTEGRATION_ENV["REDIS_URL"],
            redis_key_prefix=redis_prefix,
            router_cache_ttl_s=30,  # changes must arrive by pub/sub, not by expiry
        )
        apps.append(TestClient(create_app(settings)))
    for client in apps:
        assert client.app.state.service.store.wait_subscribed()
    yield apps
    for client in apps:
        client.app.state.service.close()


def _send(clients, rows, n, prefix):
    for i in range(n):
        client = clients[i % len(clients)]
        resp = client.post("/predict", json={"features": rows[i % len(rows)],
                                             "request_id": f"{prefix}-{i}"})
        assert resp.status_code == 200, resp.text
    for client in clients:
        assert client.app.state.service.mirrors.wait(20)
        client.app.state.service.writer.flush()


def test_shadow_compare_promote_and_rollback_across_two_replicas(
    gateways, pg_pool, admin_headers, rows
):
    a, b = gateways
    assert a.get("/health").json()["production_version"] == "v1"

    # An admin change on A reaches B at once.
    r = a.post("/admin/router", json={"candidate_version": "v2", "mode": "shadow"},
               headers=admin_headers)
    assert r.status_code == 200
    assert _wait(lambda: b.get("/health").json()["candidate_version"] == "v2")

    # Traffic split over both replicas; the report on either one sees all of it.
    _send([a, b], rows, 40, "two")
    report_b = b.get("/admin/compare", headers=admin_headers).json()
    report_a = a.get("/admin/compare", headers=admin_headers).json()
    assert report_b == report_a
    assert report_b["log_backend"] == "postgres"
    assert report_b["paired_samples"] == 40
    assert report_b["versions"]["v1"]["served"] == 40
    assert report_b["versions"]["v2"]["mirrored"] == 40
    with pg_pool.connection() as conn:
        replicas = dict(conn.execute(
            "SELECT replica, count(*) FROM prediction_log GROUP BY replica").fetchall())
    assert replicas == {"gw-a": 40, "gw-b": 40}

    # Promote on B: A serves v2 from its next request.
    r = b.post("/admin/promote", headers=admin_headers)
    assert r.status_code == 200, r.text
    assert _wait(lambda: a.get("/health").json()["production_version"] == "v2")
    served = a.post("/predict", json={"features": rows[0], "request_id": "after"}).json()
    assert served["model_version"] == "v2"
    models = a.get("/admin/models", headers=admin_headers).json()
    promote = next(e for e in models["release_audit"] if e["action"] == "promote"
                   and e["to_version"] == "v2")
    assert promote["actor"] == "gw-b"
    assert promote["details"]["paired_samples"] == 40
    assert promote["details"]["window_id"] == report_b["window_id"]

    # Roll back on A: B is back on v1, the experiment is over on both.
    assert a.post("/admin/rollback", headers=admin_headers).status_code == 200
    assert _wait(lambda: b.get("/health").json()["production_version"] == "v1")
    assert b.get("/health").json()["mode"] == "off"


def test_window_reset_on_one_replica_applies_to_both(gateways, admin_headers, rows):
    a, b = gateways
    a.post("/admin/router", json={"candidate_version": "v2", "mode": "shadow"},
           headers=admin_headers)
    _send([a, b], rows, 10, "reset")
    assert a.get("/admin/compare", headers=admin_headers).json()["paired_samples"] == 10
    window = b.post("/admin/compare/reset", headers=admin_headers).json()["window_id"]
    assert _wait(lambda: a.get("/admin/compare", headers=admin_headers).json()["window_id"]
                 == window)
    assert a.get("/admin/compare", headers=admin_headers).json()["paired_samples"] == 0


def test_canary_split_is_the_same_on_both_replicas(gateways, admin_headers, rows):
    a, b = gateways
    a.post("/admin/router", json={"candidate_version": "v2", "mode": "canary",
                                  "canary_percent": 30}, headers=admin_headers)
    assert _wait(lambda: b.get("/health").json()["mode"] == "canary")
    for i in range(30):
        body = {"features": rows[0], "request_id": f"caller-{i}"}
        assert (a.post("/predict", json=body).json()["model_version"]
                == b.post("/predict", json=body).json()["model_version"])


def test_promotion_waits_for_the_release_lock(gateways, admin_headers, rows, redis_prefix):
    a, b = gateways
    a.post("/admin/router", json={"candidate_version": "v2", "mode": "shadow"},
           headers=admin_headers)
    _send([a, b], rows, 30, "lock")
    client = redis.Redis.from_url(INTEGRATION_ENV["REDIS_URL"])
    lock_key = f"{redis_prefix}lock:release:{MODEL_NAME}"
    client.set(lock_key, "someone-else", px=10_000)
    r = b.post("/admin/promote", headers=admin_headers)
    assert r.status_code == 409 and "in progress" in r.json()["detail"]
    assert "gateway_release_lock_busy_total 1" in b.get("/metrics").text
    client.delete(lock_key)
    assert b.post("/admin/promote", headers=admin_headers).status_code == 200


def test_a_replica_with_an_old_state_cannot_promote_on_it(gateways, admin_headers, rows,
                                                          pg_registry):
    a, b = gateways
    a.post("/admin/router", json={"candidate_version": "v2", "mode": "shadow"},
           headers=admin_headers)
    assert _wait(lambda: b.get("/health").json()["candidate_version"] == "v2")
    _send([a, b], rows, 30, "old")
    store = b.app.state.service.store
    store.close()  # b misses the message about the next change...
    store._retry_at = time.monotonic() + 60  # ...and has just had a read error
    assert a.post("/admin/router", json={"candidate_version": "v3", "mode": "shadow"},
                  headers=admin_headers).status_code == 200
    assert b.get("/health").json()["candidate_version"] == "v2"
    r = b.post("/admin/promote", headers=admin_headers)
    assert r.status_code == 409
    failed = {c["gate"] for c in r.json()["detail"]["promotion_gates"]["checks"]
              if not c["passed"]}
    assert "min_samples" in failed  # v3 has no evidence yet
    assert pg_registry.get_production() == "v1"


def test_a_lock_that_expires_during_the_report_stops_the_promotion(
        gateways, admin_headers, rows, redis_prefix, pg_registry, monkeypatch):
    a, b = gateways
    a.post("/admin/router", json={"candidate_version": "v2", "mode": "shadow"},
           headers=admin_headers)
    _send([a, b], rows, 30, "slow")
    service = a.app.state.service
    report = service._report
    client = redis.Redis.from_url(INTEGRATION_ENV["REDIS_URL"])

    def slow_report(state):
        result = report(state)
        client.delete(f"{redis_prefix}lock:release:{MODEL_NAME}")  # as if it took 30 s
        return result

    monkeypatch.setattr(service, "_report", slow_report)
    r = a.post("/admin/promote", headers=admin_headers)
    assert r.status_code == 409 and "expired" in r.json()["detail"]
    assert pg_registry.get_production() == "v1"


def test_an_admin_call_without_the_registry_is_refused(gateways, admin_headers, monkeypatch):
    a, _ = gateways

    def away():
        raise ConnectionError("no route to host")

    monkeypatch.setattr(a.app.state.service.registry, "get_production", away)
    r = a.post("/admin/router", json={"candidate_version": "v2", "mode": "shadow"},
               headers=admin_headers)
    assert r.status_code == 503 and "cannot be read" in r.json()["detail"]
    assert a.get("/health").status_code == 200  # requests go on
