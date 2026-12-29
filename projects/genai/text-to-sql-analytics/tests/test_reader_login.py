# Author: Animesh Kumar Dubey

"""PostgreSQL, past the guard: the reader login, its connections and the pool (needs DATABASE_URL).
Every statement here goes straight to the executor, as if the guard had let it through."""

import contextlib
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from sqlagent.events.worker import refuses_record
from sqlagent.executor import ExecutionError, PostgresExecutor
from sqlagent.guard import ALLOWED_FUNCTIONS, SqlGuard
from sqlagent.pgpool import Pool, PoolTimeout, is_outage
from sqlagent.semantic import load_semantic_layer
from sqlagent.store.base import QueryLogEntry
from sqlagent.store.postgres import PostgresAppStore
from sqlagent.warehouse import loader
from sqlagent.warehouse.generator import generate
from sqlagent.warehouse.reader import ReaderError, check_reader, ensure_reader_login, reader_conninfo
from sqlagent.warehouse.schema import TABLES

from .conftest import DATABASE_URL, unique
from .test_events import query_event
from .test_guard import allowed_function_queries

pytestmark = pytest.mark.postgres

LOGIN = conninfo_to_dict(DATABASE_URL or "").get("user", "portfolio")
AUDIT = "SELECT user_id, question FROM {app}.query_log"


@pytest.fixture(scope="module")
def executor(pg_settings):
    ex = PostgresExecutor(DATABASE_URL, schema=pg_settings.warehouse_schema, app_schema=pg_settings.db_schema)
    yield ex
    ex.close()


@pytest.mark.parametrize(
    "sql",
    [
        f"SET ROLE {LOGIN}",
        f"SELECT set_config('role', '{LOGIN}', true)",
        f"SELECT set_config('session_authorization', '{LOGIN}', true)",
        "SELECT set_config('transaction_read_only', 'off', true)",
        "SELECT pg_read_file('/etc/passwd')",
        "SELECT pg_ls_dir('/')",
        "SELECT * FROM pg_authid",
        "SELECT lo_import('/etc/passwd')",
        "COPY (SELECT 1) TO PROGRAM 'id'",
        # leaving the transaction
        f"RESET ROLE; {AUDIT}",
        f"COMMIT; {AUDIT}",
        "COMMIT; CREATE TABLE {app}.stolen (a int)",
        # SQL inside a string, which the guard cannot see
        f"SELECT query_to_xml('{AUDIT}', true, false, '')",
        "SELECT schema_to_xml('{app}', true, false, '')",
        "SELECT table_to_xml('{app}.query_log', true, false, '')",
        f"""SELECT (ts_stat($q$SELECT to_tsvector('simple', set_config('role', 'none', true) ||
            query_to_xml('{AUDIT}', true, false, '')::text)$q$)).word""",
        f"SELECT (ts_stat($q$SELECT to_tsvector('simple', set_config('role', '{LOGIN}', true))$q$)).word",
    ],
)
def test_nothing_reaches_more_than_the_warehouse(executor, pg_settings, sql):
    with pytest.raises(ExecutionError):
        executor.execute(sql.replace("{app}", pg_settings.db_schema), 10)
    # and the connection it used is as harmless as before
    who = executor.execute("SELECT session_user, current_user, current_setting('transaction_read_only')", 1)
    assert who.rows == [["texttosql_reader", "texttosql_reader", "on"]]


def test_the_guard_refuses_every_other_function_of_this_server(executor, pg_settings):
    """Two walls: this function runs here (one region's caller would read all of them), so the guard stops it."""
    whole = f"SELECT length(schema_to_xml('{pg_settings.warehouse_schema}', true, false, '')::text)"
    assert executor.execute(whole, 1).rows[0][0] > 100_000
    guard = SqlGuard(load_semantic_layer(), physical_schema=pg_settings.warehouse_schema)
    names = [r[0] for r in executor.execute("SELECT DISTINCT proname::text FROM pg_proc", 10_000).rows]
    assert len(names) > 2_000
    allowed = {n for n in names if guard.check(f"SELECT \"{n}\"('a')").allowed}
    allowed |= {n for n in names if guard.check(f"SELECT {n}(store_id, 'a', true, '') FROM stores").allowed}
    aliases = {"char_length", "character_length", "ceiling", "btrim", "ltrim", "rtrim", "substr", "strpos", "pow"}
    aliases |= {"date_part", "concat_ws", "var_pop", "var_samp", "stddev_pop", "stddev_samp"}
    aliases |= {"mod", "like", "interval"}  # rendered as %, LIKE and INTERVAL
    assert allowed <= set(ALLOWED_FUNCTIONS) | aliases


def test_every_allowed_function_runs_on_postgres(executor, pg_settings):
    guard = SqlGuard(load_semantic_layer(), physical_schema=pg_settings.warehouse_schema)
    for sql in allowed_function_queries():
        assert executor.execute(guard.check(sql).executable_sql, 500).row_count, sql


def test_a_large_result_is_read_row_by_row_and_stopped(executor):
    """60 numbers of 131,000 digits in every row: gigabytes, if they were collected first."""
    who = executor.execute("SELECT pg_backend_pid()", 1).rows
    wide = ", ".join(["x"] * 60)
    started = time.monotonic()
    with pytest.raises(ExecutionError, match="larger than 16 MB"):
        executor.execute(f"SELECT {wide} FROM (SELECT POWER(10::numeric, 131000) AS x FROM orders) t", 500)
    assert time.monotonic() - started < 4
    assert executor.execute("SELECT pg_backend_pid()", 1).rows == who  # the query was cancelled, not the connection


def test_results_have_their_columns_and_the_truncated_flag(executor):
    none = executor.execute('SELECT store_id, store_name AS "a b" FROM stores WHERE false', 5)
    assert none.columns == ["store_id", "a b"] and none.rows == [] and not none.truncated
    all_rows = "SELECT store_id FROM stores ORDER BY 1"
    assert executor.execute(all_rows, 24).truncated is False
    some = executor.execute(all_rows, 23)
    assert some.truncated and some.row_count == 23 and some.columns == ["store_id"]


def test_a_region_stays_a_region_whatever_an_alias_holds(executor, pg_settings):
    schema = pg_settings.warehouse_schema
    leak = f"x, n FROM (SELECT store_region, COUNT(*) AS n FROM {schema}.stores GROUP BY 1) q --"
    assert executor.execute(f"SELECT 1 AS {leak}", 10).row_count == 4  # it runs, past the guard
    guard = SqlGuard(load_semantic_layer(), physical_schema=schema)
    assert guard.check(f"SELECT 1 AS $${leak}$$ FROM stores", "West").executable_sql is None


# -- the login ----------------------------------------------------------------------------


def test_a_login_that_could_do_more_is_refused(pg_settings):
    ex = PostgresExecutor(
        DATABASE_URL,
        schema=pg_settings.warehouse_schema,
        app_schema=pg_settings.db_schema,
        reader_conninfo=DATABASE_URL,
    )
    try:
        with pytest.raises(ReaderError, match="may only read the warehouse"):
            ex.check_login()
        assert not ex.ping()
    finally:
        ex.close()


@pytest.fixture
def role(pg_settings):
    """A role name of its own; the role is dropped afterwards."""
    name = unique("it_reader")
    yield name
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        if conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (name,)).fetchone():
            conn.execute(f"DROP OWNED BY {name}")
            conn.execute(f"DROP ROLE {name}")


def test_the_reader_login_is_created_repaired_and_checked(pg_settings, role):
    reader = reader_conninfo(DATABASE_URL, role)
    ensure_reader_login(DATABASE_URL, reader)
    ensure_reader_login(DATABASE_URL, reader)  # again: nothing to do
    app, warehouse = pg_settings.db_schema, pg_settings.warehouse_schema
    with psycopg.connect(DATABASE_URL, autocommit=True) as admin:
        admin.execute(f"ALTER ROLE {role} NOLOGIN PASSWORD NULL")  # as the previous version created it
        ensure_reader_login(DATABASE_URL, reader)
        with psycopg.connect(reader, autocommit=True) as conn:
            check_reader(conn, warehouse, app)
            for grant, revoke, why in (
                (f"SELECT ON {app}.query_log TO", f"ALL ON {app}.query_log FROM", "application tables"),
                (f"INSERT ON {warehouse}.stores TO", f"ALL ON {warehouse}.stores FROM", "may change the warehouse"),
                ("pg_read_all_data TO", "pg_read_all_data FROM", "predefined role"),
            ):
                admin.execute(f"GRANT {grant} {role}")
                with pytest.raises(ReaderError, match=why):
                    check_reader(conn, warehouse, app)
                admin.execute(f"REVOKE {revoke} {role}")
            check_reader(conn, warehouse, app)
        # a login whose password is not derived belongs to somebody else and keeps it (servers that
        # trust local connections do not even look at the password)
        stored = "SELECT rolpassword FROM pg_authid WHERE rolname = %s"
        before = admin.execute(stored, (role,)).fetchone()
        with contextlib.suppress(ReaderError):
            ensure_reader_login(DATABASE_URL, make_conninfo(reader, password="not the password"))
        assert admin.execute(stored, (role,)).fetchone() == before


def test_replicas_that_start_together_create_the_reader_once(pg_settings, role):
    reader = reader_conninfo(DATABASE_URL, role)
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(lambda _: ensure_reader_login(DATABASE_URL, reader), range(8)))


def test_a_second_installation_does_not_take_over_the_reader(pg_settings, role):
    """A role belongs to the whole server: changing its password would lock the first one out."""
    ensure_reader_login(DATABASE_URL, reader_conninfo(DATABASE_URL, role))
    other = unique("it_other")
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        conn.execute(f"CREATE ROLE {other} SUPERUSER LOGIN PASSWORD 'other'")
        conn.execute(f"ALTER ROLE {role} NOLOGIN")  # so that servers which trust local logins look at it too
    try:
        app = make_conninfo(DATABASE_URL, user=other, password="other")
        with pytest.raises(ReaderError, match="WAREHOUSE_READER_ROLE"):
            ensure_reader_login(app, reader_conninfo(app, role))
        ensure_reader_login(DATABASE_URL, reader_conninfo(DATABASE_URL, role))  # its owner may
        with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
            conn.execute(f"ALTER ROLE {role} NOLOGIN")
            conn.execute(f"COMMENT ON ROLE {role} IS 'sqlagent reader of a_login_that_is_gone'")
        ensure_reader_login(DATABASE_URL, reader_conninfo(DATABASE_URL, role))
    finally:
        with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
            conn.execute(f"DROP ROLE {other}")


def test_a_login_without_createrole_gets_the_statement_for_the_administrator(pg_settings, role):
    plain = unique("it_plain")
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        conn.execute(f"CREATE ROLE {plain} LOGIN PASSWORD 'plain'")
    try:
        app = make_conninfo(DATABASE_URL, user=plain, password="plain")
        with pytest.raises(ReaderError, match=f"CREATE ROLE {role} LOGIN"):
            ensure_reader_login(app, reader_conninfo(app, role))
    finally:
        with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
            conn.execute(f"DROP ROLE {plain}")


# -- connections and outages --------------------------------------------------------------


def test_questions_are_answered_while_the_warehouse_is_reloaded(pg_settings, executor, monkeypatch):
    """The new tables are built beside the old ones, which stay readable until the swap."""
    seen, original = [], loader.index_sql

    def while_loading(table, schema):
        seen.append(executor.execute("SELECT COUNT(*) FROM stores", 1).rows[0][0])
        return original(table, schema)

    monkeypatch.setattr(loader, "index_sql", while_loading)
    schemas = (pg_settings.warehouse_schema, "texttosql_reader", pg_settings.db_schema)
    loader.load_postgres(generate(seed=7, scale=0.1), DATABASE_URL, *schemas)
    assert seen == [24] * len(TABLES)
    assert executor.execute("SELECT COUNT(*) FROM stores", 1).rows == [[24]]


def test_connections_that_the_server_closed_are_replaced_unnoticed(pg_settings):
    ex = PostgresExecutor(DATABASE_URL, schema=pg_settings.warehouse_schema, app_schema=pg_settings.db_schema)
    try:
        pid = ex.execute("SELECT pg_backend_pid()", 1).rows[0][0]
        with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
            conn.execute("SELECT pg_terminate_backend(%s, 2000)", (pid,))
        assert ex.execute("SELECT pg_backend_pid()", 1).rows[0][0] != pid
    finally:
        ex.close()


def test_a_waiter_gets_the_place_of_a_discarded_connection(pg_settings):
    pool = Pool(DATABASE_URL, 1)
    taken, release = threading.Event(), threading.Event()

    def break_one():
        with pool.connection() as conn:
            taken.set()
            release.wait(5)
            conn.close()

    thread = threading.Thread(target=break_one)
    thread.start()
    taken.wait(5)
    with pytest.raises(PoolTimeout), pool.connection(timeout=0.05):
        pass
    threading.Timer(0.2, release.set).start()
    started = time.monotonic()
    with pool.connection(timeout=5) as conn:
        conn.execute("SELECT 1")
    assert time.monotonic() - started < 3
    thread.join()
    pool.close()


def test_data_the_database_cannot_hold_is_not_an_outage(pg_settings):
    store = PostgresAppStore(DATABASE_URL, pg_settings.db_schema, 1)
    try:
        for bad in ({"question": "a\x00b"}, {"row_count": 2**40}, {"occurred_at": "yesterday-ish"}):
            entry = QueryLogEntry.from_event(query_event(event_id=unique("e"), query_id=unique("q"), **bad))
            with pytest.raises(psycopg.Error) as err:
                store.record_query(entry)
            assert refuses_record(err.value) and not is_outage(err.value), bad
        with store.pool.connection() as conn, pytest.raises(psycopg.Error) as err:
            conn.execute("SELECT * FROM a_table_of_the_next_migration")
        assert is_outage(err.value) and not refuses_record(err.value)
    finally:
        store.close()
