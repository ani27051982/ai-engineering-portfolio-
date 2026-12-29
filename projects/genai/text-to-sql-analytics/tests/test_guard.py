# Author: Animesh Kumar Dubey

"""The SQL guard: every rule, the rewrites, and injection attempts carried in literals."""

from pathlib import Path

import pytest
import yaml

from sqlagent.generation.llm_generator import LLMGenerator
from sqlagent.guard import ALLOWED_FUNCTIONS, SqlGuard, tables_in
from sqlagent.semantic import load_semantic_layer

from .helpers import FakeChat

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


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT s.to_jsonb FROM stores s",
        'SELECT s."to_jsonb" FROM stores s',
        "SELECT s.num_nulls FROM stores s",
        # a name made elsewhere in the statement does not vouch for it
        "SELECT s.to_jsonb, 1 AS to_jsonb FROM stores s",
        "SELECT s.to_jsonb FROM stores s JOIN (SELECT 1 AS to_jsonb) x ON true",
        "SELECT (SELECT q.to_jsonb FROM stores q) FROM (SELECT 1 AS to_jsonb) q",
        "SELECT q.count FROM (SELECT count(*) AS count FROM orders) q(x)",
        "WITH a AS (SELECT store_id FROM stores) SELECT a.count, count(*) AS count FROM a GROUP BY 1",
    ],
)
def test_a_function_written_like_a_column_is_refused(guard, sql):
    """PostgreSQL reads s.to_jsonb as to_jsonb(s) unless s has a column of that name."""
    assert guard.check(sql, tenant="West").rules == ["denied_function"]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT q.count FROM (SELECT count(*) FROM orders) q",
        "SELECT q.sum FROM (SELECT sum(quantity) FROM order_items) q",
        "WITH a AS (SELECT store_id, rank() OVER (ORDER BY store_id) AS rank FROM stores) SELECT a.rank FROM a",
        "WITH a(count) AS (SELECT store_id FROM stores) SELECT a.count FROM a",
        "SELECT x.y FROM stores x(y)",
        "SELECT u.store_id FROM (SELECT * FROM stores UNION ALL SELECT * FROM stores) u",
    ],
)
def test_a_real_column_may_have_the_name_of_a_function(guard, sql):
    assert guard.check(sql, tenant="West").allowed


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM query_log WHERE 1 IN (WITH query_log AS (SELECT 1 AS a) SELECT a FROM query_log)",
        "WITH query_log AS (SELECT * FROM query_log) SELECT * FROM query_log",
        "WITH a AS (SELECT * FROM b), b AS (SELECT 1 AS n) SELECT * FROM a",
        "SELECT * FROM (WITH c AS (SELECT 1 AS n) SELECT * FROM c) z JOIN c ON true",
        'WITH "Query_log" AS (SELECT 1 AS n) SELECT * FROM query_log',
    ],
)
def test_a_with_query_counts_only_where_it_is_known(guard, sql):
    assert guard.check(sql).rules == ["table_not_allowed"]


def test_with_queries_may_read_earlier_and_outer_ones(guard):
    sql = "WITH a AS (SELECT 1 AS n), b AS (SELECT n FROM a) SELECT n FROM b WHERE n IN (SELECT n FROM a)"
    assert guard.check(sql).allowed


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


# -- functions, types and syntax: allow lists ---------------------------------------------

SQL_STRING = "'SELECT set_config(''role'', ''none'', true)'"
UNLISTED = [
    # run SQL from a string, or read by the name of a table
    f"ts_stat({SQL_STRING})",
    f"ts_rewrite('a', {SQL_STRING})",
    "schema_to_xml('warehouse', true, false, '')",
    "schema_to_xmlschema('warehouse', true, false, '')",
    "database_to_xmlschema(true, false, '')",
    "table_to_xmlschema('orders', true, false, '')",
    f"query_to_xmlschema({SQL_STRING}, true, false, '')",
    "cursor_to_xml('c', 1, true, false, '')",
    # session, server and catalog
    "nextval('query_log_id_seq')",
    "to_regclass('query_log')",
    "has_schema_privilege('public', 'USAGE')",
    "txid_status(1)",
    "inet_server_port()",
    "getvariable('x')",
    "current_query()",
    # memory
    "repeat('x', 1000000000)",
    "lpad('x', 1000000000)",
    # a name nobody has heard of yet
    "a_function_added_next_year(1)",
]


@pytest.mark.parametrize("dialect", ["postgres", "duckdb"])
@pytest.mark.parametrize("call", UNLISTED)
def test_functions_off_the_allow_list_are_refused_wherever_they_stand(dialect, call):
    guard = SqlGuard(LAYER, dialect=dialect)
    name, arguments = call.split("(", 1)
    for written in (call, f'"{name}"({arguments}', call.replace(name, name.upper(), 1)):
        for sql in (
            f"SELECT {written}",
            f"SELECT store_id FROM stores WHERE {written} IS NULL",
            f"SELECT store_id FROM stores ORDER BY {written}",
            f"SELECT COUNT(*) FROM stores s JOIN orders o ON {written} IS NULL",
            f"WITH t AS (SELECT {written} AS x) SELECT x FROM t",
            f"SELECT (SELECT CAST({written} AS TEXT))",
        ):
            result = guard.check(sql, tenant="West")
            assert "denied_function" in result.rules, sql
            assert "allow list" in result.error_message() or "not a warehouse column" in result.error_message()


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT public.sum(store_id) FROM stores",  # somebody else's function with an allowed name
        "SELECT 'pg_authid'::regclass",
        "SELECT '<a/>'::xml",
        "SELECT ARRAY[1, 2]",
        "SELECT 'a' COLLATE \"C\"",
        "SELECT store_id OPERATOR(pg_catalog.+) 1 FROM stores",
        r"SELECT U&'\0061'",
        r"SELECT E'\x61'",
        "SELECT N'a'",
        "SELECT $1",
        "SELECT * FROM orders TABLESAMPLE SYSTEM (1)",
        "SELECT * FROM (VALUES (1)) AS v(a)",
        "SELECT o.order_id FROM orders o JOIN LATERAL (SELECT 1 AS x) l ON true",
        "SELECT store_name::char(10000000) FROM stores",
        "SELECT * FROM orders FETCH FIRST 5 ROWS WITH TIES",
        "SELECT user",
        "SELECT current_role FROM stores",
        "SELECT s.pg_typeof FROM stores s",
    ],
)
def test_syntax_and_types_off_the_allow_list_are_refused(guard, sql):
    result = guard.check(sql)
    assert not result.allowed and set(result.rules) & {"syntax_not_allowed", "denied_function"}, result.rules


def test_dollar_quotes_and_comments_do_not_reach_the_server(guard):
    result = guard.check("SELECT $a$it's; DROP$a$ AS x /* pg_sleep(1) */ FROM stores -- end")
    assert result.allowed and "'it''s; DROP'" in result.executable_sql
    assert "/*" not in result.executable_sql and "--" not in result.executable_sql


LEAK = "x, store_region FROM warehouse.stores --"
RAW_TEXT = [f"$${LEAK}$$", f"$t${LEAK}$t$", f"N'{LEAK}'", f"E'{LEAK}'", f"U&'{LEAK}'"]


def raw_text_statements():
    for text in RAW_TEXT:
        yield f"SELECT 1 AS {text} FROM stores"
        yield f"SELECT 1 {text} FROM stores"
        yield f"SELECT store_name FROM stores AS {text}"
        yield f"SELECT * FROM stores AS s({text}, b)"
        yield f"SELECT * FROM (SELECT 1) AS {text}"
        yield f"WITH t({text}) AS (SELECT 1) SELECT * FROM t"
    yield f'SELECT EXTRACT("{LEAK}" FROM order_date) FROM orders'
    yield 'SELECT EXTRACT("year FROM order_date), (SELECT 1), extract(year" FROM order_date) FROM orders'


@pytest.mark.parametrize("dialect", ["postgres", "duckdb"])
def test_text_that_is_printed_without_quotes_must_be_a_plain_word(dialect):
    guard = SqlGuard(LAYER, dialect=dialect)
    for sql in raw_text_statements():
        result = guard.check(sql, tenant="West")
        assert result.executable_sql is None and set(result.rules) <= {"syntax_not_allowed", "parse_error"}, sql
    for sql in ('SELECT 1 AS "a "" b, c --"', "SELECT 1 AS größe", "SELECT order_id AS n$1 FROM orders AS Ärger"):
        assert guard.check(sql, tenant="West").allowed, sql


@pytest.mark.parametrize("dialect", ["postgres", "duckdb"])
def test_sql_that_does_not_read_back_as_the_checked_tree_is_refused(dialect, monkeypatch):
    """The second lock: even if the check above missed a hiding place, the text is parsed again."""
    monkeypatch.setattr("sqlagent.guard._is_plain", lambda node: True)
    guard = SqlGuard(LAYER, dialect=dialect)
    for sql in (f"SELECT 1 AS $${LEAK}$$ FROM stores", f'SELECT EXTRACT("{LEAK}" FROM order_date) FROM orders'):
        result = guard.check(sql, tenant="West")
        assert result.executable_sql is None and result.canonical_sql is None
        assert "does not read back" in result.error_message()


def test_a_refused_function_has_its_postgresql_name(guard):
    for sql, name in (
        ("SELECT STRING_AGG(category, ',') FROM products", "function string_agg()"),
        ("SELECT BOOL_OR(true)", "function bool_or()"),
        ("SELECT LPAD('a', 3)", "function lpad()"),
        ("SELECT store_id FROM stores WHERE store_name ~* 'x'", "operator ~*"),
        ("SELECT a_name_nobody_knows(1)", "function a_name_nobody_knows()"),
    ):
        [violation] = guard.check(sql).violations
        assert violation.message.startswith(name + " is not"), violation.message


def nested(select: str, levels: int) -> str:
    sql = "SELECT store_name AS x FROM stores"
    for i in range(levels):
        sql = f"SELECT {select} AS x FROM ({sql}) q{i}"
    return sql


@pytest.mark.parametrize(
    "sql",
    [
        nested("x || x", 24),
        nested("CASE WHEN x > 'a' THEN x ELSE x END", 24),
        nested("MAX(x) || MAX(x)", 24),
        "WITH c0 AS (SELECT 'a' AS x)"
        + "".join(f", c{i} AS (SELECT x || x AS x FROM c{i - 1})" for i in range(1, 25))
        + " SELECT x FROM c24",
        "WITH c0 AS (SELECT store_id AS x FROM stores)"
        + "".join(f", c{i} AS (SELECT a.x FROM c{i - 1} a JOIN c{i - 1} b ON a.x = b.x)" for i in range(1, 25))
        + " SELECT x FROM c24",
        "SELECT 'a' AS a0" + "".join(f", a{i - 1} || a{i - 1} AS a{i}" for i in range(1, 25)),
    ],
    ids=["subqueries", "case", "aggregates", "with", "joins", "aliases"],
)
def test_expressions_that_double_with_every_level_are_refused(guard, sql):
    assert guard.check(sql).rules == ["too_complex"]


def test_ordinary_nesting_is_not_too_complex(guard):
    assert guard.check(nested("x || '-' || x", 3)).allowed


BIG = f"(SELECT LENGTH(x) FROM ({nested('x || x || x || x', 12)}) z LIMIT 1)"


@pytest.mark.parametrize(
    "sql",
    [
        f"SELECT store_id FROM stores LIMIT {BIG}",
        f"SELECT store_id FROM stores OFFSET {BIG}",
        f"SELECT DISTINCT ON ({BIG}) store_id FROM stores",
        f"SELECT COUNT(*) OVER w FROM stores WINDOW w AS (ORDER BY {BIG})",
        f"SELECT COUNT(*) OVER (ORDER BY {BIG}) FROM stores",
        f"SELECT COUNT(*) FILTER (WHERE {BIG} > 1) FROM stores",
        f"SELECT 1 FROM stores GROUP BY GROUPING SETS (({BIG}))",
        f"SELECT 1 AS a UNION SELECT 2 ORDER BY {BIG}",
        f"SELECT 1 FROM stores WHERE store_id IN (SELECT 1 UNION SELECT 2 LIMIT {BIG})",
        f"SELECT 1 FROM stores WHERE store_id IN ((SELECT 1) OFFSET {BIG})",
        f"SELECT 1 FROM ((stores s JOIN orders o USING (store_id)) JOIN {BIG} q ON true)",
        f"SELECT 1 FROM ((SELECT 1 AS a) s JOIN stores t ON {BIG} > 1)",
        f"WITH unused AS {BIG} SELECT 1 FROM stores",
    ],
    ids="limit offset distinct_on window over filter grouping union_order union_limit offset_in_parentheses "
    "joined joined_on unused_with".split(),
)
def test_no_clause_hides_an_expression_that_grows(guard, sql):
    assert guard.check(sql).rules == ["too_complex"]


def chain(expression: str, start: str, levels: int) -> str:
    for _ in range(levels):
        start = expression.format(x=start)
    return f"SELECT {start} FROM order_items"


@pytest.mark.parametrize(
    "sql",
    [
        # a few hundred characters that a server writes out again and again
        chain("({x} BETWEEN false AND true)", "(quantity > 1)", 20),
        chain("({x} BETWEEN SYMMETRIC false AND true)", "(quantity > 1)", 10),
        chain("({x} IN (true, false))", "(quantity > 1)", 13),
        chain("({x} = ANY(SELECT true))", "(quantity > 1)", 15),
        chain("CASE {x} WHEN 1 THEN 2 WHEN 3 THEN 4 END", "quantity", 13),
        chain("NULLIF({x}, 1)", "quantity", 13),
        "SELECT 1 FROM " + "(SELECT *, * FROM " * 14 + "stores" + ") q" * 14,
        "SELECT LENGTH(x) FROM " + "(SELECT CAST(q AS TEXT) AS x FROM " * 25 + "stores q" + ") q" * 25,
        "SELECT COUNT(*) FROM orders GROUP BY CUBE(" + ", ".join(f"order_id + {i}" for i in range(12)) + ")",
        # tables, subqueries without a table, and WITH queries that are not computed once
        "SELECT 1 FROM stores s0" + "".join(f" JOIN stores s{i} USING (store_id)" for i in range(1, 41)),
        "SELECT 1 FROM (SELECT DISTINCT 1 AS a) s0"
        + "".join(f" JOIN (SELECT DISTINCT 1 AS a) s{i} USING (a)" for i in range(1, 41)),
        "WITH c0 AS (SELECT 1 AS x)"
        + "".join(
            f", c{i} AS NOT MATERIALIZED (SELECT a.x FROM c{i - 1} a JOIN c{i - 1} b ON a.x = b.x)"
            for i in range(1, 15)
        )
        + " SELECT x FROM c14",
        # numbers with 131,000 digits
        "SELECT " + ", ".join(["x"] * 60) + " FROM (SELECT POWER(10::numeric, 131000) AS x FROM orders) t",
        "SELECT LENGTH(" + " || ".join(["x"] * 200) + ") FROM (SELECT ('1e' || '131000')::numeric::text AS x) t",
        "SELECT LENGTH(" + " || ".join(["x"] * 200) + ") FROM (SELECT (1.0 * '1e131000')::text AS x) t",
        "SELECT LENGTH(" + " || ".join(["x"] * 200) + ") FROM (SELECT ROUND(1.0, 16000)::text AS x) t",
    ],
    ids="between symmetric in any case nullif stars rows cube joins subqueries with power cast literal round".split(),
)
def test_short_queries_that_a_server_cannot_hold_are_refused(guard, sql):
    assert guard.check(sql).rules == ["too_complex"], len(sql)


def test_ordinary_repetition_is_not_too_complex(guard):
    for sql in (
        "SELECT CASE status WHEN 'completed' THEN 1 WHEN 'cancelled' THEN 2 ELSE 3 END FROM orders",
        "SELECT channel, payment_method, COUNT(*) FROM orders GROUP BY CUBE(channel, payment_method, status)",
        "SELECT ROUND(SUM(quantity)::numeric / NULLIF(COUNT(DISTINCT order_id), 0), 2) FROM order_items",
        "SELECT 1 FROM stores a" + "".join(f" JOIN stores b{i} USING (store_id)" for i in range(10)),
        "SELECT order_id FROM orders WHERE order_date BETWEEN DATE '2025-01-01' AND DATE '2025-02-01'",
    ):
        assert guard.check(sql).allowed, sql


def test_tenant_filter_keeps_the_joins_of_a_parenthesised_group(guard):
    sql = (
        "SELECT r.reason FROM orders o JOIN (order_items i JOIN returns r ON r.order_item_id = i.order_item_id) "
        "ON i.order_id = o.order_id"
    )
    result = guard.check(sql, tenant="West")
    assert result.allowed and "warehouse.returns" in result.executable_sql
    named = guard.check("SELECT s.a FROM stores AS s(a, b)", tenant="West")
    assert "AS s(a, b)" in named.executable_sql


def test_fetch_first_is_a_limit(guard):
    result = guard.check("SELECT order_id FROM orders FETCH FIRST 5 ROWS ONLY")
    assert result.limit == 5 and result.executable_sql.endswith("LIMIT 5")
    assert guard.check("SELECT order_id FROM orders FETCH FIRST 9999 ROWS ONLY").limit == 501


def test_plain_numeric_keeps_its_decimals_on_duckdb(guard, shared_executor):
    sql = guard.check("SELECT ROUND((1 / 3.0)::numeric, 4) AS x").executable_sql
    assert shared_executor.execute(sql, 1).rows == [[0.3333]]


CALLS = {
    "count": "COUNT(DISTINCT brand)",
    "sum": "SUM(unit_price)",
    "avg": "ROUND(AVG(unit_price), 2)",
    "min": "MIN(product_name)",
    "max": "MAX(unit_cost)",
    "stddev": "ROUND(STDDEV(unit_price)::numeric, 3)",
    "variance": "ROUND(VARIANCE(unit_price)::numeric, 3)",
    "corr": "ROUND(CORR(unit_price, unit_cost)::numeric, 4)",
    "percentile_cont": "PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price)",
    "percentile_disc": "PERCENTILE_DISC(0.9) WITHIN GROUP (ORDER BY unit_price)",
    "row_number": "ROW_NUMBER() OVER (ORDER BY product_id)",
    "rank": "RANK() OVER (ORDER BY brand)",
    "dense_rank": "DENSE_RANK() OVER (ORDER BY brand)",
    "percent_rank": "PERCENT_RANK() OVER (ORDER BY product_id)",
    "cume_dist": "CUME_DIST() OVER (ORDER BY product_id)",
    "ntile": "NTILE(4) OVER (ORDER BY product_id)",
    "lag": "LAG(brand) OVER (ORDER BY product_id)",
    "lead": "LEAD(unit_price, 1, 0) OVER (ORDER BY product_id)",
    "first_value": "FIRST_VALUE(product_id) OVER (ORDER BY product_id)",
    "last_value": "LAST_VALUE(product_id) OVER (ORDER BY product_id)",
    "nth_value": "NTH_VALUE(product_id, 2) OVER (ORDER BY product_id)",
    "coalesce": "COALESCE(unit_price, 0)",
    "nullif": "NULLIF(unit_price, 0)",
    "greatest": "GREATEST(unit_price, unit_cost)",
    "least": "LEAST(unit_price, unit_cost)",
    "abs": "ABS(-unit_price)",
    "round": "ROUND(unit_price, 1)",
    "ceil": "CEILING(unit_price)",
    "floor": "FLOOR(unit_price)",
    "trunc": "TRUNC(unit_price, 1)",
    "sign": "SIGN(unit_price)",
    "sqrt": "ROUND(SQRT(unit_price)::numeric, 4)",
    "power": "POWER(product_id, 2)",
    "ln": "ROUND(LN(unit_price)::numeric, 4)",
    "exp": "ROUND(EXP(1.0)::numeric, 4)",
    "date_trunc": "DATE_TRUNC('quarter', launch_date)::date",
    "extract": "EXTRACT(YEAR FROM launch_date)",
    "to_char": "TO_CHAR(launch_date, 'YYYY-MM')",
    "make_date": "MAKE_DATE(2025, 3, 5)",
    "current_date": "CURRENT_DATE > DATE '2020-01-01'",
    "lower": "LOWER(brand)",
    "upper": "UPPER(brand)",
    "trim": "TRIM(brand)",
    "length": "LENGTH(product_name)",
    "substring": "SUBSTRING(product_name FROM 1 FOR 3)",
    "left": "LEFT(product_name, 3)",
    "right": "RIGHT(product_name, 3)",
    "concat": "CONCAT(brand, '-', category)",
    "position": "POSITION('a' IN product_name)",
}


def allowed_function_queries():
    assert set(CALLS) == set(ALLOWED_FUNCTIONS)
    for call in CALLS.values():
        yield f"SELECT {call} AS x FROM products ORDER BY 1 LIMIT 20"


def test_every_allowed_function_runs_on_duckdb(guard, shared_executor):
    for sql in allowed_function_queries():
        result = guard.check(sql)
        assert result.allowed, (sql, result.error_message())
        assert shared_executor.execute(result.executable_sql, 500).row_count, sql


def test_the_prompts_name_the_allowed_functions(runtime):
    chat = FakeChat(['{"sql": "SELECT 1"}', '{"sql": "SELECT 1"}'])
    generator = LLMGenerator(chat)
    context = runtime.agent.context("orders by channel")
    generator.generate("orders by channel", context)
    generator.repair("orders by channel", context, "SELECT 1", "problem")
    for prompt in chat.prompts:
        assert "date_trunc" in prompt and "percentile_cont" in prompt and "$functions" not in prompt
