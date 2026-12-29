# Integration tests against the real PostgreSQL: the full payment flow, cached balances equal
# the sum of postings, the database's own double-entry and append-only guards, migrations,
# and the seeded demo producing exactly the same reports as the in-memory goldens.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import shutil
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import psycopg
import pytest

from ledger.api import build_runtime
from ledger.config import Settings
from ledger.db import MIGRATIONS_DIR, MigrationError, make_pool, migrate
from ledger.demo import run_demo
from ledger.store.memory import system_account_id
from ledger.store.postgres import PostgresStore
from tests.conftest import Api
from tests.integration.conftest import REALM, seeded_pg_runtime, signed_in
from tests.realm import bearer

pytestmark = [pytest.mark.integration, pytest.mark.postgres]
GOLDEN = Path(__file__).resolve().parents[1] / "fixtures" / "golden"


def test_full_flow_and_cached_balances_equal_postings(pg_api):
    api = pg_api
    api.merchant()
    api.merchant("nimbus-cafe", fee_bps=250, fee_fixed=25)
    ids = []
    for n, (amount, currency) in enumerate([(10_000, "USD"), (2_500, "EUR"), (777, "GBP"), (12_345, "INR")]):
        p = api.payment(amount, currency, merchant_id="nimbus-cafe" if n % 2 else "acme-books")
        ids.append(p["id"])
    assert api.post(f"/v1/payments/{ids[0]}/capture", {"amount": 9_000}).json()["state"] == "CAPTURED"
    assert api.post(f"/v1/payments/{ids[1]}/capture", {}).json()["fee_amount"] == 87  # 62.5 rounds to 62, plus 25
    api.post(f"/v1/payments/{ids[1]}/refunds", {"amount": 500, "reason": "partial"})
    assert api.post(f"/v1/payments/{ids[2]}/void").json()["state"] == "VOIDED"
    assert api.post(f"/v1/payments/{ids[2]}/capture").status_code == 409
    detail = api.get(f"/v1/payments/{ids[1]}").json()
    assert [h["to_state"] for h in detail["history"]] == ["CREATED", "AUTHORIZED", "CAPTURED", "PARTIALLY_REFUNDED"]
    assert len(detail["ledger_transaction_ids"]) == 3
    tb = api.get("/v1/ledger/trial-balance").json()
    assert tb["balanced"] is True and tb["transaction_count"] == 8  # 4 authorize, 2 capture, 1 refund, 1 void
    # the spec's check: every cached balance equals the sum of its postings
    assert api.runtime.service.verify_balances() == []
    with api.runtime.store.uow() as w:
        for account in w.list_accounts():
            bal = w.get_balance(account.id)
            postings = w.list_postings(account.id, 500)
            assert bal.debits == sum(p.amount for p, _ in postings if p.direction == "DEBIT")
            assert bal.credits == sum(p.amount for p, _ in postings if p.direction == "CREDIT")


def test_system_account_ids_match_the_memory_store(pg_runtime):
    with pg_runtime.store.uow() as w:
        accounts = [a for a in w.list_accounts() if a.system]
    assert len(accounts) == 20
    assert all(a.id == system_account_id(a.code, a.currency) for a in accounts)


def _conn(pg_runtime):
    return pg_runtime.store.pool.connection()


def test_pooled_connections_keep_the_default_row_factory(pg_runtime):
    # Regression: a unit of work set dict_row on a pooled connection and never reset it,
    # so later direct users of the pool (migrations, probes) got dicts instead of tuples.
    store = pg_runtime.store
    for _ in range(store.pool.max_size * 2):
        with store.uow() as uow:
            uow.c.execute("SELECT 1")
    for _ in range(store.pool.max_size):
        with store.pool.connection() as conn:
            assert conn.execute("SELECT 1").fetchone() == (1,)


def test_database_rejects_an_unbalanced_transaction(pg_runtime):
    cash = system_account_id("cash:clearing", "USD")
    bank = system_account_id("bank:settlement", "USD")
    with pytest.raises(psycopg.errors.CheckViolation, match="unbalanced"), _conn(pg_runtime) as conn:
        conn.execute("INSERT INTO ledger_transactions (id, type, created_at) VALUES ('t1', 'MANUAL', now())")
        conn.execute(
            "INSERT INTO postings (transaction_id, account_id, direction, amount, currency, created_at) "
            "VALUES ('t1', %s, 'DEBIT', 100, 'USD', now()), ('t1', %s, 'CREDIT', 99, 'USD', now())",
            (cash, bank),
        )
    with pytest.raises(psycopg.errors.CheckViolation, match="at least 2"), _conn(pg_runtime) as conn:
        conn.execute("INSERT INTO ledger_transactions (id, type, created_at) VALUES ('t2', 'MANUAL', now())")
        conn.execute(
            "INSERT INTO postings (transaction_id, account_id, direction, amount, currency, created_at) "
            "VALUES ('t2', %s, 'DEBIT', 100, 'USD', now())",
            (cash,),
        )
    with pytest.raises(psycopg.errors.CheckViolation, match="has 0 posting"), _conn(pg_runtime) as conn:
        conn.execute("INSERT INTO ledger_transactions (id, type, created_at) VALUES ('t3', 'MANUAL', now())")
    with _conn(pg_runtime) as conn:
        assert conn.execute("SELECT count(*) FROM ledger_transactions").fetchone()[0] == 0


def test_text_that_postgres_cannot_store_is_a_client_error(pg_api):
    pg_api.merchant()
    body = {"merchant_id": "acme-books", "amount": 1, "currency": "USD"}
    assert pg_api.post("/v1/payments", {**body, "customer_ref": "a\x00b"}).status_code == 400
    assert pg_api.post("/v1/merchants", {"id": "acme\n", "name": "x"}).status_code == 400
    assert pg_api.post("/v1/payments/a%00b/void").status_code == 404
    assert pg_api.get("/v1/accounts/a%00b").status_code == 404
    assert pg_api.get("/v1/payments", merchant_id="a\x00b").status_code == 400
    header = "processor_ref,payment_id,amount,currency,status,settled_at\n"
    csv = (header + "psp_\x00,,1,USD,SETTLED,2026-12-16\n").encode()
    assert pg_api.post("/v1/reconciliations", content=csv, headers={"Content-Type": "text/csv"}).status_code == 400


def test_the_database_keeps_who_did_what(pg_api):
    merchant = pg_api.merchant()
    paid = pg_api.payment(1_000)
    omar = REALM.person("omar", "payments-operator")
    pg_api.post(f"/v1/payments/{paid['id']}/capture", headers=bearer(omar))
    history = pg_api.get(f"/v1/payments/{paid['id']}").json()["history"]
    assert [h["by"] for h in history] == ["ivy", "ivy", "omar"]
    with pg_api.runtime.store.pool.connection() as conn:
        ids = conn.execute("SELECT DISTINCT actor_id FROM payment_events ORDER BY 1").fetchall()
    assert ids == [("id-of-ivy",), ("id-of-omar",)]
    other = {"headers": bearer(REALM.merchant("someone-else"))}
    assert pg_api.client.get(f"/v1/payments/{paid['id']}", **other).status_code == 404
    own = pg_api.client.get("/v1/payments", headers=bearer(REALM.merchant(merchant["id"]))).json()
    assert [p["id"] for p in own["items"]] == [paid["id"]]


def test_no_free_connection_is_a_quick_503(pg_url):
    settings = Settings(
        database_url=pg_url,
        db_pool_max=2,
        db_pool_timeout_s=0.3,
        outbox_relay_enabled=False,
        replica_id="it",
        sign_in=REALM.sign_in,
    )
    rt = build_runtime(settings, store=PostgresStore.connect(settings))
    api = Api(signed_in(rt, raise_server_exceptions=False), rt)
    try:
        api.merchant()
        with rt.store.pool.connection(), rt.store.pool.connection():
            for r in (api.get("/v1/payments"), api.post("/v1/merchants", {"id": "late", "name": "x"}, key="late")):
                assert r.status_code == 503 and r.headers["Retry-After"] == "1"
                assert r.json()["code"] == "service_unavailable" and r.json()["request_id"]
            assert api.get("/readyz").status_code == 503 and api.get("/healthz").status_code == 200
        assert api.post("/v1/merchants", {"id": "late", "name": "x"}, key="late").status_code == 201
        assert api.get("/readyz").status_code == 200
    finally:
        rt.store.close()


def test_journal_is_append_only(pg_api):
    pg_api.merchant()
    pg_api.payment(1_000, capture=True)
    for sql in (
        "UPDATE postings SET amount = amount + 1",
        "DELETE FROM postings",
        "UPDATE ledger_transactions SET description = 'x'",
        "DELETE FROM payment_events",
        "TRUNCATE postings CASCADE",
        "TRUNCATE payment_events",
    ):
        with pytest.raises(psycopg.errors.InsufficientPrivilege, match="append-only"), _conn(pg_api.runtime) as conn:
            conn.execute(sql)


@pytest.mark.parametrize(
    "order", [("payment_events", "ledger_transactions"), ("ledger_transactions", "payment_events")], ids=str
)
def test_new_guards_do_not_get_in_the_way_of_live_payments(pg_url, tmp_path, order):
    # Old pods take payments while the new one migrates. A new payment writes its first event
    # before the journal, a capture the journal before its event; a settlement file writes
    # both for a minute.
    released = tmp_path / "migrations"
    released.mkdir()
    for path in sorted(MIGRATIONS_DIR.glob("*.sql"))[:3]:
        shutil.copy(path, released)
    pool = make_pool(pg_url, max_size=3)
    first, second = order
    try:
        migrate(pool, released)
        with ThreadPoolExecutor(1) as executor, pool.connection() as payment:
            payment.execute(f"INSERT INTO {first} SELECT * FROM {first} WHERE false")  # the table lock is enough
            migration = executor.submit(migrate, pool)
            waiting = "SELECT count(*) FROM pg_locks WHERE relation = %s::regclass AND NOT granted"
            while not payment.execute(waiting, (first,)).fetchone()[0]:
                assert not migration.done()
                time.sleep(0.01)
            payment.execute(f"INSERT INTO {second} SELECT * FROM {second} WHERE false")
            with pool.connection() as other:  # another payment, while the first is still open
                other.execute(f"INSERT INTO {first} SELECT * FROM {first} WHERE false")
            assert not migration.done()
        assert len(migration.result(10)) == 4
    finally:
        pool.close()


def test_dead_connections_are_given_up(pg_url):
    # Real timeouts need a cut network; here: the settings reach libpq, and the URL wins.
    for url, idle in ((pg_url, "30"), (pg_url + "&keepalives_idle=7", "7")):
        pool = make_pool(url)
        try:
            with pool.connection() as conn:
                options = conn.info.get_parameters()
        finally:
            pool.close()
        assert (options["keepalives_idle"], options["tcp_user_timeout"]) == (idle, "30000")


def test_migrations_are_idempotent_and_checksummed(pg_url, tmp_path):
    pool = make_pool(pg_url, max_size=1)
    try:
        assert migrate(pool) == [
            "001_ledger_core.sql",
            "002_payments_outbox_idempotency.sql",
            "003_reconciliation_statements.sql",
            "004_journal_guards.sql",
            "005_payment_events_guard.sql",
            "006_payment_events_actor.sql",
            "007_reconciliations_actor.sql",
        ]
        assert migrate(pool) == []
        changed = tmp_path / "migrations"
        shutil.copytree(Path(__file__).resolve().parents[2] / "migrations", changed)
        (changed / "002_payments_outbox_idempotency.sql").write_text("-- edited\n", encoding="utf-8")
        with pytest.raises(MigrationError, match="changed after it was applied"):
            migrate(pool, changed)
    finally:
        pool.close()


def test_seeded_demo_on_postgres_matches_the_memory_goldens(pg_url):
    rt = seeded_pg_runtime(pg_url, seed=42)
    try:
        client = signed_in(rt)
        result = run_demo(client, seed=42, payments=200)
        golden1 = json.loads((GOLDEN / "reconciliation_day1.json").read_text())
        golden2 = json.loads((GOLDEN / "reconciliation_day2.json").read_text())
        assert result["reports"][0] == golden1
        assert result["reports"][1] == golden2
        assert result["rerun_identical"] is True
        assert result["trial_balance"] == json.loads((GOLDEN / "trial_balance.json").read_text())
        assert rt.service.verify_balances() == []
        # the report is served byte for byte as it was stored, with who uploaded the file after it
        rec = client.get(f"/v1/reconciliations/{golden2['id']}")
        with rt.store.pool.connection() as conn:
            stored = conn.execute("SELECT report FROM reconciliations WHERE id = %s", (golden2["id"],)).fetchone()[0]
        assert rec.content == (stored[:-1] + ',"by":"ivy"}').encode() and json.loads(stored) == golden2
    finally:
        rt.store.close()


def test_migrate_command_applies_then_reports_up_to_date(pg_url, capsys):
    from ledger import migrate as migrate_cmd

    assert migrate_cmd.main(["--database-url", pg_url]) == 0
    first = capsys.readouterr().out.splitlines()
    assert first[0].startswith("applied: ") and first[1].startswith("schema version: ")
    assert migrate_cmd.main(["--database-url", pg_url]) == 0
    assert capsys.readouterr().out.splitlines() == ["applied: nothing (up to date)", first[1]]
