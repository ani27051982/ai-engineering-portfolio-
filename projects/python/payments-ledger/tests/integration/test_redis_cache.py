# Integration tests for the Redis fast path (DB 11 locally): completed responses are cached
# with a TTL and replayed from Redis; a Redis outage falls back to Postgres.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from ledger.api import build_runtime, create_app
from ledger.metrics import Metrics
from ledger.store.postgres import PostgresStore
from tests.conftest import INTEGRATION_ENV, Api
from tests.integration.conftest import pg_settings

pytestmark = [pytest.mark.integration, pytest.mark.postgres, pytest.mark.redis]

BODY = {"merchant_id": "acme-books", "amount": 1_234, "currency": "EUR"}


def make_api(pg_url, redis_url, prefix):
    settings = pg_settings(pg_url, redis_url=redis_url, redis_key_prefix=prefix)
    rt = build_runtime(settings, store=PostgresStore.connect(settings), metrics=Metrics())
    return Api(TestClient(create_app(rt, start_relay=False), raise_server_exceptions=False), rt)


def test_replay_comes_from_redis(pg_url, redis_prefix):
    import redis

    api = make_api(pg_url, INTEGRATION_ENV["REDIS_URL"], redis_prefix)
    try:
        api.merchant()
        first = api.post("/v1/payments", BODY, key="redis-1")
        client = redis.Redis.from_url(INTEGRATION_ENV["REDIS_URL"])
        keys = list(client.scan_iter(match=f"{redis_prefix}idem:*"))
        assert len(keys) == 2  # merchant + payment
        assert 86_000 < client.ttl(keys[0]) <= 86_400
        again = api.post("/v1/payments", BODY, key="redis-1")
        assert again.content == first.content and again.headers["Idempotent-Replayed"] == "true"
        assert api.runtime.metrics.get("ledger_idempotent_replays_total", source="redis") == 1
        assert api.post("/v1/payments", {**BODY, "amount": 1}, key="redis-1").status_code == 422
        assert api.get("/readyz").json()["checks"]["redis"] == "ok"
        client.close()
    finally:
        api.runtime.close()


def test_redis_down_falls_back_to_postgres(pg_url, redis_prefix):
    api = make_api(pg_url, "redis://localhost:6390/11", redis_prefix)  # nothing listens there
    try:
        api.merchant()
        first = api.post("/v1/payments", BODY, key="redis-2")
        again = api.post("/v1/payments", BODY, key="redis-2")
        assert first.status_code == 201 and again.headers["Idempotent-Replayed"] == "true"
        assert api.runtime.metrics.get("ledger_idempotent_replays_total", source="store") == 1
        assert api.runtime.metrics.total("ledger_redis_errors_total") >= 3
        ready = api.get("/readyz")
        assert ready.status_code == 200 and ready.json()["checks"]["redis"].startswith("degraded")
    finally:
        api.runtime.close()
