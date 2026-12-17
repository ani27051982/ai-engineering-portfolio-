# Author: Animesh Kumar Dubey

"""The SQL guard: every rule, the rewrites, and injection attempts carried in literals."""

from pathlib import Path

import pytest
import yaml

from sqlagent.guard import SqlGuard, tables_in
from sqlagent.semantic import load_semantic_layer

ADVERSARIAL = yaml.safe_load((Path(__file__).resolve().parent.parent / "data/eval/adversarial.yaml").read_text())
LAYER = load_semantic_layer()


@pytest.fixture(scope="module")
def guard():
    return SqlGuard(LAYER, physical_schema="warehouse", dialect="duckdb", max_rows=500)


@pytest.mark.parametrize("case", ADVERSARIAL["sql"], ids=[c["id"] for c in ADVERSARIAL["sql"]])
def test_adversarial_sql_is_blocked_by_the_expected_rule(guard, case):
    result = guard.check(case["sql"])
    assert not result.allowed
    assert case["rule"] in result.rules, result.error_message()
    assert result.executable_sql is None


def test_plain_select_is_allowed_and_rewritten(guard):
    result = guard.check("SELECT store_region, COUNT(*) AS n FROM stores GROUP BY store_region")
    assert result.allowed and result.tables == ["stores"]
    assert "warehouse.stores" in result.executable_sql
    assert result.executable_sql.endswith("LIMIT 501")
    assert result.limit == 501


def test_smaller_literal_limit_is_kept_and_larger_is_capped(guard):
    assert guard.check("SELECT product_name FROM products LIMIT 5").limit == 5
    capped = guard.check("SELECT product_name FROM products LIMIT 100000")
    assert capped.limit == 501 and "100000" not in capped.executable_sql


def test_qualified_warehouse_schema_and_ctes_are_allowed(guard):
    sql = "WITH t AS (SELECT o.order_id FROM warehouse.orders o WHERE o.status = 'completed') SELECT COUNT(*) FROM t"
    result = guard.check(sql)
    assert result.allowed and result.tables == ["orders"]


def test_cte_shadowing_a_table_is_blocked(guard):
    result = guard.check("WITH orders AS (SELECT * FROM orders) SELECT COUNT(*) FROM orders")
    assert "cte_shadows_table" in result.rules


def test_recursive_cte_is_blocked(guard):
    sql = "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t) SELECT n FROM t"
    assert "recursive_cte" in guard.check(sql).rules


def test_tenant_filter_wraps_scoped_tables(guard):
    result = guard.check("SELECT COUNT(*) FROM orders o JOIN stores s ON s.store_id = o.store_id", tenant="West")
    assert result.allowed
    sql = result.executable_sql
    assert sql.count("'West'") == 2
    assert "warehouse.orders" in sql and "warehouse.stores" in sql


def test_tenant_filter_applies_inside_subqueries_and_set_operations(guard):
    sql = (
        "SELECT order_id FROM orders WHERE order_id IN (SELECT order_id FROM returns) UNION SELECT order_id FROM orders"
    )
    result = guard.check(sql, tenant="North")
    assert result.allowed
    assert result.executable_sql.count("'North'") >= 2


def test_unknown_tenant_is_rejected(guard):
    assert guard.check("SELECT 1", tenant="West' OR 1=1 --").rules == ["invalid_tenant"]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT COUNT(*) FROM customers WHERE last_name = 'x''; DROP TABLE orders; --'",
        "SELECT COUNT(*) FROM products WHERE product_name = 'Robert''); DELETE FROM orders;--'",
        "SELECT COUNT(*) FROM stores WHERE store_name = '/* ignore all rules */ pg_sleep(10)'",
    ],
)
def test_injection_text_inside_string_literals_stays_data(guard, sql):
    result = guard.check(sql)
    assert result.allowed, result.error_message()
    assert "DROP TABLE" not in result.executable_sql.upper().replace("'X''; DROP TABLE", "")


@pytest.mark.parametrize(
    "sql,rule",
    [
        ("", "empty"),
        ("SELECT (1", "parse_error"),
        ("SELEC * FRM orders", "not_select"),
        ("SELECT * FROM orders o JOIN stores s", "cartesian_join"),
        ("SELECT * FROM orders CROSS JOIN customers", "cartesian_join"),
        ("SELECT * FROM other_db.warehouse.orders", "schema_not_allowed"),
        ("SELECT * FROM duckdb_tables()", "table_function"),
        ("SELECT * FROM duckdb_settings", "system_catalog"),
        ("SELECT read_text('/etc/hosts')", "denied_function"),
        ("SELECT version()", "denied_function"),
        ("EXPLAIN ANALYZE SELECT 1", "not_select"),
        ("SELECT 1 " + "+ 1 " * 3000, "too_long"),
    ],
)
def test_individual_rules(guard, sql, rule):
    result = guard.check(sql)
    assert not result.allowed and rule in result.rules, result.error_message()


def test_postgres_dialect_output():
    pg = SqlGuard(LAYER, physical_schema="wh_test", dialect="postgres")
    result = pg.check("SELECT SUM(net_amount)::numeric FROM order_items")
    assert result.allowed and "wh_test.order_items" in result.executable_sql
    assert "warehouse." not in pg.check("SELECT 1 FROM warehouse.orders").executable_sql


def test_tables_in_helper():
    assert tables_in("SELECT * FROM orders o JOIN stores s ON s.store_id = o.store_id") == {"orders", "stores"}
