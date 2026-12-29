# Tests for the DuckDB executor: results and their size, explain, read-only access,
# locked config and timeouts; and which PostgreSQL errors count as an outage.
#
# Author: Animesh Kumar Dubey

import psycopg
import pytest

from sqlagent.executor import DuckDBExecutor, ExecutionError, PostgresExecutor, QueryResult


def test_execute_returns_columns_rows_and_truncation(shared_executor):
    result = shared_executor.execute("SELECT store_id, store_name FROM warehouse.stores ORDER BY store_id", 5)
    assert result.columns == ["store_id", "store_name"]
    assert result.row_count == 5 and result.truncated
    again = QueryResult.from_dict(result.to_dict())
    assert again.rows == result.rows and again.truncated


def test_a_result_that_is_too_large_is_an_error(shared_executor, monkeypatch):
    sql = "SELECT store_name FROM warehouse.stores"
    whole = shared_executor.execute(sql, 100)
    assert whole.row_count == 24 and not whole.truncated
    monkeypatch.setattr("sqlagent.executor.MAX_RESULT_BYTES", 100)
    with pytest.raises(ExecutionError, match="larger than") as err:
        shared_executor.execute(sql, 100)
    assert err.value.kind == "error"  # the generator may ask for less
    assert shared_executor.execute(sql, 2).truncated


@pytest.mark.parametrize(
    "error,kind",
    [
        (psycopg.errors.OutOfMemory, "error"),  # what the query asked for, not the server's absence
        (psycopg.errors.ConfigurationLimitExceeded, "error"),
        (psycopg.errors.AdminShutdown, "unavailable"),
        (psycopg.errors.TooManyConnections, "unavailable"),
    ],
)
def test_the_fault_of_a_query_is_not_an_outage(error, kind, monkeypatch):
    executor = PostgresExecutor(None, reader_conninfo="postgresql://reader@db.invalid/x")

    def fail(*_):
        raise error("as the server says")

    monkeypatch.setattr(executor._query_pool, "connection", fail)
    with pytest.raises(ExecutionError) as err:
        executor.execute("SELECT 1", 1)
    assert err.value.kind == kind


def test_explain_estimates_rows(shared_executor):
    small = shared_executor.explain("SELECT * FROM warehouse.stores")
    large = shared_executor.explain("SELECT * FROM warehouse.order_items a JOIN warehouse.order_items b ON true")
    assert 0 < small < large


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE TABLE warehouse.x (a INT)",
        "DELETE FROM warehouse.orders",
        "INSERT INTO warehouse.stores (store_id) VALUES (999)",
    ],
)
def test_the_connection_is_read_only_even_without_the_guard(shared_executor, sql):
    with pytest.raises(ExecutionError) as err:
        shared_executor.execute(sql, 10)
    assert err.value.kind == "read_only"


def test_external_access_and_configuration_are_locked(shared_executor):
    with pytest.raises(ExecutionError):
        shared_executor.execute("SELECT * FROM read_csv('/etc/hosts')", 10)
    with pytest.raises(ExecutionError):
        shared_executor.execute("SET enable_external_access = true", 10)


def test_statement_timeout_interrupts(warehouse_path):
    slow = DuckDBExecutor(warehouse_path, timeout_ms=150)
    try:
        with pytest.raises(ExecutionError) as err:
            slow.execute(
                "SELECT COUNT(*) FROM warehouse.order_items a, warehouse.order_items b, warehouse.orders c "
                "WHERE a.quantity + b.quantity + c.order_id % 7 = 3",
                10,
            )
        assert err.value.kind == "timeout"
    finally:
        slow.close()


def test_info_distinct_values_and_ping(shared_executor):
    info = shared_executor.info()
    assert info.backend == "duckdb" and len(info.data_version) == 16
    values = shared_executor.distinct_values()
    assert values[("stores", "store_region")] == ["East", "North", "South", "West"]
    assert shared_executor.ping()


def test_missing_warehouse_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        DuckDBExecutor(tmp_path / "none.duckdb")
