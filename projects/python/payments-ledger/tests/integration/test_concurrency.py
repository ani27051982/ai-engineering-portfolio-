# Integration tests for concurrency on the real PostgreSQL: twenty concurrent identical
# requests make exactly one payment, racing captures of one payment serialize on its row
# lock, many payments posting to shared accounts never deadlock or drift, and a long
# settlement file neither blocks other payments nor loses its idempotency key.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

import psycopg
import pytest
from fastapi.testclient import TestClient

from ledger.api import build_runtime, create_app
from ledger.store.postgres import PostgresStore
from tests.conftest import Api
from tests.integration.conftest import pg_settings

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


def test_auth_and_capture_never_deadlocks_with_a_plain_capture(pg_api):
    # In USD the ids of cash:clearing and revenue:fees sort before the two auth accounts, so
    # these two calls blocked each other when every journal entry locked only its own rows.
    pg_api.merchant()
    waiting = [pg_api.payment(1_000 + i)["id"] for i in range(80)]
    body = {"merchant_id": "acme-books", "amount": 500, "currency": "USD", "capture": True}

    def flow(i):
        if i % 2:
            return [pg_api.post("/v1/payments", body).status_code for _ in range(10)]
        return [pg_api.post(f"/v1/payments/{pid}/capture").status_code for pid in waiting[i * 5 : i * 5 + 10]]

    codes = [code for result in burst(16, flow) for code in result]
    assert set(codes) == {200, 201}
    assert pg_api.runtime.service.verify_balances() == []


class PausedStore:
    """Stops a settlement run after its first settled row until ``resume`` is set."""

    def __init__(self, service):
        self.settling, self.resume = threading.Event(), threading.Event()
        real = service._post

        def post(ctx, tx_type, *args, **kwargs):
            tx = real(ctx, tx_type, *args, **kwargs)
            if tx_type == "SETTLE" and not self.settling.is_set():
                self.settling.set()
                self.resume.wait(30)
            return tx

        service._post = post


def settlement(payments):
    rows = "".join(f"{p['processor_ref']},{p['id']},{p['amount']},USD,SETTLED,2026-12-16\n" for p in payments)
    return ("processor_ref,payment_id,amount,currency,status,settled_at\n" + rows).encode()


CSV = {"Content-Type": "text/csv"}


def test_other_payments_go_on_while_a_settlement_file_runs(pg_api):
    pg_api.merchant()
    in_file = [pg_api.payment(1_000 + i, capture=True) for i in range(3)]
    other = pg_api.payment(9_000, capture=True)
    paused = PausedStore(pg_api.runtime.service)
    with ThreadPoolExecutor(8) as pool:
        run = pool.submit(pg_api.post, "/v1/reconciliations", content=settlement(in_file), headers=dict(CSV))
        assert paused.settling.wait(10)
        try:
            # shared accounts (cash:clearing) are free: captures and refunds in USD go through
            assert pool.submit(pg_api.payment, 700, capture=True).result(3)["state"] == "CAPTURED"
            refund = pool.submit(pg_api.post, f"/v1/payments/{other['id']}/refunds", {"amount": 100})
            assert refund.result(3).status_code == 201
            # a payment in the file and a second file wait a moment, then say "retry"
            busy = pool.submit(pg_api.post, f"/v1/payments/{in_file[0]['id']}/refunds", {"amount": 1}, key="busy")
            second = pool.submit(pg_api.post, "/v1/reconciliations", content=settlement([other]), headers=dict(CSV))
            for response in (busy.result(10), second.result(10)):
                assert response.status_code == 503 and int(response.headers["Retry-After"]) >= 1
            assert "another settlement file" in second.result().json()["detail"]
        finally:
            paused.resume.set()
        report = run.result(20)
    assert report.status_code == 201 and report.json()["summary"]["matched"] == 3
    # the refund that was told to retry works now, under the same key
    assert pg_api.post(f"/v1/payments/{in_file[0]['id']}/refunds", {"amount": 1}, key="busy").status_code == 201
    assert pg_api.runtime.service.verify_balances() == []
    assert pg_api.runtime.service.trial_balance()["balanced"]


WAITING_FOR_A_PAYMENT = """
    SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'
       AND pid IN (SELECT pid FROM pg_locks WHERE relation = 'payments'::regclass)"""


def test_waiting_for_a_payment_in_a_running_file_leaves_connections_free(pg_url):
    settings = replace(pg_settings(pg_url), db_pool_max=4)
    rt = build_runtime(settings, store=PostgresStore.connect(settings))
    api = Api(TestClient(create_app(rt, start_relay=False), raise_server_exceptions=False), rt)
    try:
        api.merchant()
        in_file = [api.payment(1_000 + i, capture=True) for i in range(4)]
        paused = PausedStore(rt.service)
        with ThreadPoolExecutor(8) as pool:
            run = pool.submit(api.post, "/v1/reconciliations", content=settlement(in_file), headers=dict(CSV))
            assert paused.settling.wait(10)
            try:
                refunds = [
                    pool.submit(api.post, f"/v1/payments/{p['id']}/refunds", {"amount": 1}, key=f"r-{p['id']}")
                    for p in in_file[:3]
                ]
                with psycopg.connect(pg_url, autocommit=True) as conn:
                    while conn.execute(WAITING_FOR_A_PAYMENT).fetchone()[0] < 3:
                        time.sleep(0.01)
                other = api.get("/v1/payments")  # no connection is free now; this one waits 3 s at most
                assert other.status_code == 200, other.text
                assert {r.result(10).status_code for r in refunds} == {503}
            finally:
                paused.resume.set()
            assert run.result(20).status_code == 201
        with rt.store.uow() as work:
            assert work.get_payment(in_file[0]["id"], lock=True) is not None
            assert work.c.execute("SHOW lock_timeout").fetchone()["lock_timeout"] == "5s"  # for the balances
    finally:
        rt.store.close()


def test_a_settlement_file_waits_longer_for_the_balances_than_a_request(pg_url, monkeypatch):
    monkeypatch.setattr("ledger.db.LOCK_TIMEOUT_MS", 300)  # every connection of this pool
    settings = pg_settings(pg_url)
    rt = build_runtime(settings, store=PostgresStore.connect(settings))
    api = Api(TestClient(create_app(rt, start_relay=False), raise_server_exceptions=False), rt)
    try:
        api.merchant()
        data = settlement([api.payment(1_000, capture=True)])
        with ThreadPoolExecutor(1) as pool:
            with rt.store.uow() as work:
                bank = work.find_account("bank:settlement", "USD")
                work.lock_balances([bank.id])
                run = pool.submit(api.post, "/v1/reconciliations", content=data, headers=dict(CSV))
                time.sleep(1.5)
            report = run.result(20)
        assert report.status_code == 201 and report.json()["summary"]["matched"] == 1
    finally:
        rt.store.close()


def test_a_settlement_file_that_fails_at_the_end_changes_nothing(pg_api, monkeypatch):
    pg_api.merchant()
    payments = [pg_api.payment(1_000 + i, capture=True) for i in range(3)]
    before = pg_api.runtime.service.trial_balance()["currencies"]

    def broken(self, *args):
        raise RuntimeError("out of disk")

    with monkeypatch.context() as m:
        from ledger.store.postgres import _PgUow

        m.setattr(_PgUow, "_add_to_balances", broken)
        r = pg_api.post("/v1/reconciliations", content=settlement(payments), headers=dict(CSV), key="all-or-nothing")
        assert r.status_code == 500
    assert pg_api.runtime.service.trial_balance()["currencies"] == before
    assert pg_api.get(f"/v1/payments/{payments[0]['id']}").json()["state"] == "CAPTURED"
    again = pg_api.post("/v1/reconciliations", content=settlement(payments), headers=dict(CSV), key="all-or-nothing")
    assert again.status_code == 201 and again.json()["summary"]["matched"] == 3
    assert pg_api.runtime.service.verify_balances() == []


def test_a_retry_never_takes_the_key_of_a_running_settlement(pg_url):
    settings = pg_settings(pg_url, idempotency_lock_timeout_s=0.9)
    rt = build_runtime(settings, store=PostgresStore.connect(settings))
    api = Api(TestClient(create_app(rt, start_relay=False), raise_server_exceptions=False), rt)
    try:
        api.merchant()
        data = settlement([api.payment(1_000, capture=True)])
        paused = PausedStore(rt.service)
        with ThreadPoolExecutor(2) as pool:
            run = pool.submit(api.post, "/v1/reconciliations", content=data, headers=dict(CSV), key="day-1")
            assert paused.settling.wait(10)
            time.sleep(2)  # more than twice the lock timeout
            try:
                r = api.post("/v1/reconciliations", content=data, headers=dict(CSV), key="day-1")
                assert r.status_code == 409 and r.json()["code"] == "request_in_progress"
            finally:
                paused.resume.set()
            first = run.result(20)
        assert first.status_code == 201 and first.json()["summary"]["matched"] == 1
        again = api.post("/v1/reconciliations", content=data, headers=dict(CSV), key="day-1")
        assert again.headers["Idempotent-Replayed"] == "true" and again.content == first.content
    finally:
        rt.store.close()
