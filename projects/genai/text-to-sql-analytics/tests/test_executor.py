# Tests for the DuckDB executor: results, explain, read-only access, locked
# config and timeouts.
#
# Author: Animesh Kumar Dubey

import pytest

from sqlagent.executor import DuckDBExecutor, ExecutionError, QueryResult


def test_execute_returns_columns_rows_and_truncation(shared_executor):
    result = shared_executor.execute("SELECT store_id, store_name FROM warehouse.stores ORDER BY store_id", 5)
    assert result.columns == ["store_id", "store_name"]
    assert result.row_count == 5 and result.truncated
    again = QueryResult.from_dict(result.to_dict())
    assert again.rows == result.rows and again.truncated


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
