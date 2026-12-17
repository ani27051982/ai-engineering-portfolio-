# Integration tests for concurrency on the real PostgreSQL: twenty concurrent identical
# requests make exactly one payment, racing captures of one payment serialize on its row
# lock, and many payments posting to shared accounts never deadlock or drift.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.postgres]

BODY = {"merchant_id": "acme-books", "amount": 4_200, "currency": "USD", "customer_ref": "cust-burst"}


def burst(n, fn):
    barrier = threading.Barrier(n)

    def run(i):
        barrier.wait()
        return fn(i)

    with ThreadPoolExecutor(n) as pool:
        return list(pool.map(run, range(n)))


def test_twenty_concurrent_identical_requests(pg_api):
    pg_api.merchant()
    responses = burst(20, lambda i: pg_api.post("/v1/payments", BODY, key="burst-key-1"))
    fresh = [r for r in responses if r.status_code == 201 and r.headers.get("Idempotent-Replayed") != "true"]
    replays = [r for r in responses if r.headers.get("Idempotent-Replayed") == "true"]
    in_progress = [r for r in responses if r.status_code == 409]
    assert len(fresh) == 1
    assert len(replays) + len(in_progress) == 19
    assert all(r.json()["code"] == "request_in_progress" and r.headers["Retry-After"] for r in in_progress)
    assert all(r.content == fresh[0].content for r in replays)
    with pg_api.runtime.store.pool.connection() as conn:
        assert conn.execute("SELECT count(*) FROM payments").fetchone()[0] == 1
        assert conn.execute("SELECT count(*) FROM ledger_transactions").fetchone()[0] == 1
        assert conn.execute("SELECT count(*) FROM outbox").fetchone()[0] == 2  # created + authorized
        assert conn.execute("SELECT status FROM idempotency_keys").fetchone()[0] == "COMPLETED"
    # a retry after the burst always replays
    late = pg_api.post("/v1/payments", BODY, key="burst-key-1")
    assert late.headers["Idempotent-Replayed"] == "true" and late.content == fresh[0].content
    print(f"burst: 1 created, {len(replays)} replayed, {len(in_progress)} in progress (409)")


def test_racing_captures_with_different_keys(pg_api):
    pg_api.merchant()
    p = pg_api.payment(5_000)
    responses = burst(10, lambda i: pg_api.post(f"/v1/payments/{p['id']}/capture", {}, key=f"cap-{i}"))
    codes = sorted(r.status_code for r in responses)
    assert codes.count(200) == 1 and codes.count(409) == 9
    assert all(r.json()["code"] == "illegal_transition" for r in responses if r.status_code == 409)
    assert pg_api.runtime.service.verify_balances() == []


def test_many_payments_on_shared_accounts(pg_api):
    pg_api.merchant()
    pg_api.merchant("nimbus-cafe")

    def flow(i):
        merchant = "acme-books" if i % 2 else "nimbus-cafe"
        r = pg_api.post(
            "/v1/payments", {"merchant_id": merchant, "amount": 1_000 + i, "currency": "USD", "capture": True}
        )
        pid = r.json()["id"]
        return pg_api.post(f"/v1/payments/{pid}/refunds", {"amount": 100, "reason": "r"}).status_code

    assert burst(16, flow) == [201] * 16
    tb = pg_api.runtime.service.trial_balance()
    assert tb["balanced"] and tb["transaction_count"] == 48
    assert pg_api.runtime.service.verify_balances() == []
