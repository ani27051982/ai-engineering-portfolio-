# Shared pytest fixtures: an offline environment for every test, an in-memory ledger app
# with a deterministic clock and ids, and a small HTTP helper that sends Idempotency-Keys.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import itertools
import os
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from fastapi.testclient import TestClient

# Quiet JSON logs in test output unless asked for (the logging tests set their own level).
os.environ.setdefault("LOG_LEVEL", "WARNING")

from ledger.api import build_runtime, create_app
from ledger.config import Settings
from ledger.ids import IdGenerator, TickingClock
from ledger.store.memory import MemoryStore

# Integration tests read these once, here. Every test then runs with them removed from the
# environment, so the offline tests behave the same whether or not they are set.
EXTERNAL_ENV = ("DATABASE_URL", "REDIS_URL", "KAFKA_BOOTSTRAP_SERVERS")
INTEGRATION_ENV = {name: os.environ.get(name) for name in EXTERNAL_ENV}
T0 = datetime(2026, 12, 14, 9, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _offline_environment(monkeypatch):
    for name in EXTERNAL_ENV:
        monkeypatch.delenv(name, raising=False)


def pytest_collection_modifyitems(config, items):
    needs = {"postgres": "DATABASE_URL", "redis": "REDIS_URL", "kafka": "KAFKA_BOOTSTRAP_SERVERS"}
    for item in items:
        for marker, env in needs.items():
            if marker in item.keywords and not INTEGRATION_ENV[env]:
                item.add_marker(pytest.mark.skip(reason=f"{env} is not set"))


class Api:
    """TestClient wrapper: every POST gets a fresh Idempotency-Key unless one is given."""

    _keys = itertools.count(1)

    def __init__(self, client: TestClient, runtime: Any) -> None:
        self.client = client
        self.runtime = runtime

    def post(self, path: str, body: Any = None, key: str | None = None, **kwargs: Any) -> Any:
        headers = kwargs.pop("headers", {})
        if key is not False:
            headers["Idempotency-Key"] = key or f"test-key-{next(self._keys)}"
        if "content" in kwargs:
            return self.client.post(path, headers=headers, **kwargs)
        return self.client.post(path, json=body if body is not None else {}, headers=headers, **kwargs)

    def get(self, path: str, **params: Any) -> Any:
        return self.client.get(path, params=params or None)

    # shortcuts used by many tests
    def merchant(self, merchant_id: str = "acme-books", **fees: Any) -> dict[str, Any]:
        r = self.post("/v1/merchants", {"id": merchant_id, "name": f"{merchant_id} (fictional)", **fees})
        assert r.status_code == 201, r.text
        return r.json()

    def payment(
        self, amount: int = 10_000, currency: str = "USD", merchant_id: str = "acme-books", **extra: Any
    ) -> dict[str, Any]:
        r = self.post(
            "/v1/payments",
            {
                "merchant_id": merchant_id,
                "amount": amount,
                "currency": currency,
                "customer_ref": extra.pop("customer_ref", "cust-001"),
                **extra,
            },
        )
        assert r.status_code == 201, r.text
        return r.json()


def make_runtime(seed: int = 7, **settings: Any) -> Any:
    return build_runtime(
        Settings(outbox_relay_enabled=False, replica_id="test", **settings),
        store=MemoryStore(),
        ids=IdGenerator(seed),
        clock=TickingClock(T0, timedelta(milliseconds=10)),
    )


@pytest.fixture
def runtime():
    return make_runtime()


@pytest.fixture
def api(runtime) -> Api:
    return Api(TestClient(create_app(runtime, start_relay=False), raise_server_exceptions=False), runtime)


@pytest.fixture
def merchant(api) -> dict[str, Any]:
    return api.merchant()
