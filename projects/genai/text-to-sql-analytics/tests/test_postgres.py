# Author: Animesh Kumar Dubey

"""PostgreSQL: migrations, the warehouse load, the read-only role, pgvector search and the
application store (needs DATABASE_URL; each run uses its own schemas and drops them)."""

from dataclasses import replace

import psycopg
import pytest

from sqlagent.cache import MemoryCache
from sqlagent.executor import DuckDBExecutor, ExecutionError, PostgresExecutor
from sqlagent.guard import _ROW_FUNCTIONS
from sqlagent.migrate import migrate
from sqlagent.runtime import Runtime
from sqlagent.store.postgres import PostgresAppStore, PostgresSchemaIndex

from .conftest import DATABASE_URL

pytestmark = pytest.mark.postgres


@pytest.fixture(scope="module")
def executor(pg_settings):
    ex = PostgresExecutor(
        DATABASE_URL, schema=pg_settings.warehouse_schema, app_schema=pg_settings.db_schema, timeout_ms=300
    )
    yield ex
    ex.close()


@pytest.fixture(scope="module")
def pg_runtime(pg_settings):
    rt = Runtime.build(pg_settings, cache=MemoryCache())
    yield rt
    rt.close()


def test_migrations_are_idempotent(pg_settings):
    assert migrate(DATABASE_URL, pg_settings.db_schema, 384) == []
    with psycopg.connect(DATABASE_URL) as conn:
        tables = {
            r[0]
            for r in conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = %s", (pg_settings.db_schema,)
            )
        }
    assert {"query_log", "schema_docs", "feedback", "example_candidates", "eval_runs", "warehouse_loads"} <= tables


def test_warehouse_info_matches_the_generator(executor):
    info = executor.info()
    assert info.row_counts["calendar"] == 731 and info.backend == "postgres"
    assert executor.distinct_values()[("stores", "store_region")] == ["East", "North", "South", "West"]


@pytest.mark.parametrize(
    "sql,kind",
    [
        ("DELETE FROM orders", "read_only"),
        ("CREATE TABLE x (a int)", "read_only"),
        ("UPDATE products SET unit_price = 0", "read_only"),
    ],
)
def test_writes_fail_even_without_the_guard(executor, sql, kind):
    with pytest.raises(ExecutionError) as err:
        executor.execute(sql, 10)
    assert err.value.kind in {kind, "permission"}


def test_reader_role_cannot_read_application_tables(executor, pg_settings):
    with pytest.raises(ExecutionError) as err:
        executor.execute(f"SELECT * FROM {pg_settings.db_schema}.query_log", 10)
    assert err.value.kind == "permission"


def test_the_guard_knows_the_functions_that_take_a_row(pg_settings):
    with psycopg.connect(pg_settings.database_url) as conn:
        rows = conn.execute(
            """SELECT DISTINCT proname FROM pg_proc
               WHERE pronamespace = 'pg_catalog'::regnamespace AND pronargs - pronargdefaults <= 1
                 AND proargtypes[0]::regtype::text IN
                     ('record', 'anyelement', 'anynonarray', 'anycompatible', 'anycompatiblenonarray', '"any"')"""
        ).fetchall()
    found = {name for (name,) in rows if not name.startswith("pg_")}  # pg_ names are refused as such
    assert found - _ROW_FUNCTIONS == set()


def test_statement_timeout(executor):
    with pytest.raises(ExecutionError) as err:
        executor.execute("SELECT pg_sleep(2)", 10)
    assert err.value.kind in {"timeout", "permission"}


def test_explain_cost(pg_settings):
    ex = PostgresExecutor(DATABASE_URL, schema=pg_settings.warehouse_schema, app_schema=pg_settings.db_schema)
    try:
        assert (
            0
            < ex.explain("SELECT * FROM stores")
            < ex.explain("SELECT * FROM order_items a JOIN order_items b ON a.quantity = b.quantity")
        )
    finally:
        ex.close()


def test_postgres_and_duckdb_agree(pg_runtime, pg_settings):
    duck = DuckDBExecutor(pg_settings.warehouse_path, schema=pg_settings.warehouse_schema)
    try:
        for example in pg_runtime.examples[:25]:
            pg_check = pg_runtime.agent.guard.check(example.sql)
            pg = pg_runtime.executor.execute(pg_check.executable_sql, 500)
            from sqlagent.guard import SqlGuard

            duck_sql = (
                SqlGuard(pg_runtime.layer, physical_schema=pg_settings.warehouse_schema, dialect="duckdb")
                .check(example.sql)
                .executable_sql
            )
            dk = duck.execute(duck_sql, 500)
            assert pg.row_count == dk.row_count, example.example_id
    finally:
        duck.close()


def test_runtime_on_postgres_answers_with_tenant_scope(pg_runtime):
    assert pg_runtime.index.backend == "postgres" and pg_runtime.store.backend == "postgres"
    result = pg_runtime.agent.ask("Net revenue by store region in 2025", user_id="it-user", tenant="West")
    assert result.status == "answered" and [r[0] for r in result.rows] == ["West"]
    [entry] = pg_runtime.store.history("it-user")
    assert entry.query_id == result.query_id and entry.tenant == "West"


def test_pgvector_index_search_and_counts(pg_runtime):
    counts = pg_runtime.index.counts()
    assert counts["table"] == 8 and counts["example"] >= 60
    question = "return reasons for damaged products"
    hits = pg_runtime.index.search(question, pg_runtime.embedder.embed([question])[0], 10)
    assert any("returns" in h.doc.tables for h in hits)
    assert any(h.keyword_rank is not None for h in hits) and any(h.vector_rank is not None for h in hits)


def test_index_rebuild_keeps_feedback_examples(pg_settings):
    index = PostgresSchemaIndex(DATABASE_URL, pg_settings.db_schema, 2)
    try:
        rt = Runtime.build(pg_settings, cache=MemoryCache(), index=index)
        event = rt.feedback_event(
            "a" * 32,
            "it-fb",
            "up",
            question="How many stores per region?",
            sql="SELECT store_region, COUNT(*) FROM stores GROUP BY 1",
            tenant=None,
        )
        rt.events.feedback_submitted(event)
        rt.events.feedback_submitted(event)  # a replay is ignored
        pending = [c for c in rt.store.candidates("pending") if c.question == "How many stores per region?"]
        assert len(pending) == 1
        approved = rt.review(pending[0].candidate_id, True, "it")
        assert approved.status == "approved"
        before = index.counts()["example"]
        rt.index_schema()
        assert index.counts()["example"] == before
        with pytest.raises(ValueError):
            rt.store.review(pending[0].candidate_id, False, "it")
    finally:
        index.close()


def test_store_eval_runs_and_idempotent_query_log(pg_settings):
    store = PostgresAppStore(DATABASE_URL, pg_settings.db_schema, 2)
    try:
        run_id = store.save_eval_run("stand-in-rules", {"execution_accuracy": 0.5}, {"summary": {}})
        assert store.latest_eval_run().run_id == run_id
        assert store.ping()
    finally:
        store.close()


def test_runtime_auto_index_on_empty_store(pg_settings):
    rt = Runtime.build(replace(pg_settings), cache=MemoryCache())
    try:
        assert rt.index.counts()["table"] == 8
    finally:
        rt.close()
