# Tests for the synthetic warehouse generator, fiscal calendar, semantic layer
# and verified examples.
#
# Author: Animesh Kumar Dubey

from sqlagent.semantic import load_examples, load_semantic_layer
from sqlagent.warehouse.generator import fiscal_parts, generate
from sqlagent.warehouse.schema import TABLE_NAMES


def test_generator_is_deterministic():
    a, b = generate(seed=7, scale=0.05), generate(seed=7, scale=0.05)
    assert a.data_version == b.data_version
    assert a.csv_text("orders") == b.csv_text("orders")
    assert generate(seed=8, scale=0.05).data_version != a.data_version


def test_scale_changes_fact_tables_not_dimensions():
    small, larger = generate(scale=0.05).counts(), generate(scale=0.1).counts()
    assert small["calendar"] == larger["calendar"] == 731
    assert small["stores"] == larger["stores"]
    assert small["orders"] < larger["orders"]
    assert set(small) == set(TABLE_NAMES)


def test_full_warehouse_shape(warehouse_path, shared_executor):
    info = shared_executor.info()
    assert info.row_counts["calendar"] == 731
    assert info.row_counts["orders"] > 20_000
    assert info.data_version == generate(seed=7, scale=1.0).data_version


def test_fiscal_year_starts_in_february():
    from datetime import date

    assert fiscal_parts(date(2024, 2, 1))[0] == 2024
    assert fiscal_parts(date(2024, 1, 31))[0] == 2023


def test_semantic_layer_matches_the_physical_schema():
    layer = load_semantic_layer()
    assert set(layer.tables) == set(TABLE_NAMES)
    assert layer.regions == ("North", "South", "East", "West")
    assert {"orders", "stores"} <= set(layer.scoped_tables)
    assert "net_revenue" in layer.metrics


def test_verified_examples_execute(runtime):
    examples = load_examples()
    assert len(examples) >= 60
    assert len({e.example_id for e in examples}) == len(examples)
    for example in examples:
        checked = runtime.agent.guard.check(example.sql)
        assert checked.allowed, (example.example_id, checked.error_message())
        result = runtime.executor.execute(checked.executable_sql, 500)
        assert result.row_count > 0, example.example_id
