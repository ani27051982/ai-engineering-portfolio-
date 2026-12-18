# Integration tests against the real PostgreSQL: the full payment flow, cached balances equal
# the sum of postings, the database's own double-entry and append-only guards, migrations,
# and the seeded demo producing exactly the same reports as the in-memory goldens.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import shutil
from pathlib import Path

import psycopg
import pytest
from fastapi.testclient import TestClient

from ledger.api import create_app
from ledger.db import MigrationError, make_pool, migrate
from ledger.demo import run_demo
from ledger.store.memory import system_account_id
from tests.integration.conftest import seeded_pg_runtime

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
    with _conn(pg_runtime) as conn:
        assert conn.execute("SELECT count(*) FROM ledger_transactions").fetchone()[0] == 0


def test_journal_is_append_only(pg_api):
    pg_api.merchant()
    pg_api.payment(1_000, capture=True)
    for sql in (
        "UPDATE postings SET amount = amount + 1",
        "DELETE FROM postings",
        "UPDATE ledger_transactions SET description = 'x'",
        "DELETE FROM payment_events",
        "TRUNCATE postings CASCADE",
    ):
        with pytest.raises(psycopg.errors.InsufficientPrivilege, match="append-only"), _conn(pg_api.runtime) as conn:
            conn.execute(sql)


def test_migrations_are_idempotent_and_checksummed(pg_url, tmp_path):
    pool = make_pool(pg_url, max_size=1)
    try:
        assert migrate(pool) == [
            "001_ledger_core.sql",
            "002_payments_outbox_idempotency.sql",
            "003_reconciliation_statements.sql",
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
        client = TestClient(create_app(rt, start_relay=False))
        result = run_demo(client, seed=42, payments=200)
        golden1 = json.loads((GOLDEN / "reconciliation_day1.json").read_text())
        golden2 = json.loads((GOLDEN / "reconciliation_day2.json").read_text())
        assert result["reports"][0] == golden1
        assert result["reports"][1] == golden2
        assert result["rerun_identical"] is True
        assert result["trial_balance"] == json.loads((GOLDEN / "trial_balance.json").read_text())
        assert rt.service.verify_balances() == []
        # the replayed report is byte for byte the stored text
        rec = client.get(f"/v1/reconciliations/{golden2['id']}")
        assert rec.json() == golden2
    finally:
        rt.store.close()


def test_migrate_command_applies_then_reports_up_to_date(pg_url, capsys):
    from ledger import migrate as migrate_cmd

    assert migrate_cmd.main(["--database-url", pg_url]) == 0
    first = capsys.readouterr().out.splitlines()
    assert first[0].startswith("applied: ") and first[1].startswith("schema version: ")
    assert migrate_cmd.main(["--database-url", pg_url]) == 0
    assert capsys.readouterr().out.splitlines() == ["applied: nothing (up to date)", first[1]]
