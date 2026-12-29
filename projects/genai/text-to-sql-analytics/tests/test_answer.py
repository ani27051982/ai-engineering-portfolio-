# Tests for answer summaries, chart suggestions and the check that LLM summary
# numbers are grounded.
#
# Author: Animesh Kumar Dubey

import json

from sqlagent.answer import llm_summary, numbers_grounded, suggest_chart, template_summary
from sqlagent.executor import QueryResult
from sqlagent.semantic import load_semantic_layer

from .helpers import FakeChat

LAYER = load_semantic_layer()


def qr(columns, rows, truncated=False):
    return QueryResult(columns, rows, truncated, 1.0, "duckdb")


def test_single_value_summary_formats_money():
    text = template_summary("net revenue 2024", qr(["net_revenue"], [[1234567.891]]), LAYER)
    assert "1,234,567.89" in text


def test_ranked_and_time_series_summaries():
    ranked = qr(["store_region", "net_revenue"], [["West", 10.5], ["East", 30.25], ["North", 20.0]])
    assert "East" in template_summary("q", ranked, LAYER) and "West" in template_summary("q", ranked, LAYER)
    series = qr(["month", "net_revenue"], [["2024-01-01", 1.0], ["2024-02-01", 5.0], ["2024-03-01", 2.0]])
    assert "periods" in template_summary("q", series, LAYER)
    assert "no rows" in template_summary("q", qr(["a"], []))


def test_chart_suggestions():
    assert suggest_chart(qr(["n"], [[5]]))["kind"] == "number"
    bar = suggest_chart(qr(["store_region", "net_revenue"], [["West", 1.0], ["East", 2.0]]), LAYER)
    assert bar["kind"] == "bar" and bar["spec"]["$schema"].endswith("v5.json")
    assert bar["spec"]["data"]["values"][0] == {"store_region": "West", "net_revenue": 1.0}
    line = suggest_chart(qr(["month", "orders"], [["2024-01-01", 3], ["2024-02-01", 4]]), LAYER)
    assert line["kind"] == "line" and line["spec"]["encoding"]["x"]["type"] == "temporal"
    many = qr(["product_name", "units"], [[f"p{i}", i] for i in range(60)])
    assert suggest_chart(many)["kind"] == "table"
    assert suggest_chart(qr(["a", "b"], [["x", "y"], ["z", "w"]]))["kind"] == "table"


def test_pct_columns_are_already_percentages():
    result = qr(["channel", "average_discount_pct"], [["mobile", 25.0], ["online", 12.5]])
    chart = suggest_chart(result, LAYER)
    assert chart["spec"]["encoding"]["x"]["title"].endswith("(%)")
    assert "axis" not in chart["spec"]["encoding"]["x"]  # ".1%" would show 2500.0%
    summary = template_summary("q", result, LAYER)
    assert "mobile with 25%" in summary and "online with 12.5%" in summary
    rate = suggest_chart(qr(["channel", "return_rate"], [["mobile", 0.05], ["online", 0.04]]), LAYER)
    assert rate["spec"]["encoding"]["x"]["axis"] == {"format": ".1%"}


def test_llm_summary_reads_json_escapes():
    result = qr(["store_region"], [["West"]])
    chat = FakeChat([r'{"summary": "Region \u00abWest\u00bb\nonly, \"one\"."}'])
    assert llm_summary(chat, "q", "SELECT 1", result, []) == 'Region «West» only, "one".'


def test_numbers_grounded():
    result = qr(["store_region", "cancellation_rate"], [["West", 0.0712], ["East", 0.05]])
    assert numbers_grounded("West has the highest rate, 7.12%, across 2 regions.", result)
    assert not numbers_grounded("West has 9,999 cancellations.", result)


def test_llm_summary_is_dropped_when_ungrounded():
    result = qr(["net_revenue"], [[1500.0]])
    good = FakeChat([json.dumps({"summary": "Net revenue was 1,500.00."})])
    assert llm_summary(good, "q", "SELECT 1", result, ["net_revenue"]) == "Net revenue was 1,500.00."
    bad = FakeChat([json.dumps({"summary": "Net revenue was 2,750,000."})])
    assert llm_summary(bad, "q", "SELECT 1", result, []) is None
