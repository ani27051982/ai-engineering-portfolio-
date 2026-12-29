# Tests for the UI view helpers that build component, result, schema, history
# and eval frames.
#
# Author: Animesh Kumar Dubey

from sql_ui import views


def test_components_and_generator_label(bodies):
    frame = views.components_frame(bodies["readyz"])
    assert list(frame["Component"])[:2] == ["Warehouse", "SQL generator"]
    assert "offline stand-in" in frame.loc[1, "Backend"]
    assert set(frame["Healthy"]) <= {"yes", "no", ""}
    assert views.generator_label({"generator": "llm:openai:gpt-4o-mini", "is_stand_in": False}) == (
        "llm:openai:gpt-4o-mini"
    )


def test_result_frame_and_chart(bodies):
    bar = bodies["ask_bar"]
    frame = views.result_frame(bar)
    assert list(frame.columns) == ["store_region", "net_revenue"] and len(frame) == 4
    spec = views.chart_spec(bar)
    assert spec["mark"] == "bar" and "$schema" not in spec and len(spec["data"]["values"]) == 4
    assert views.chart_spec(bodies["ask_line"])["encoding"]["x"]["type"] == "temporal"
    assert views.chart_spec(bodies["ask_number"]) is None
    assert views.number_value(bodies["ask_number"]).replace(",", "").replace(".", "").isdigit()
    assert views.number_value(bar) is None


def test_number_formats():
    def number(value, fmt):
        return views.number_value({"chart": {"kind": "number", "format": fmt}, "rows": [[value]]})

    assert number(0.125, "percent") == "12.50%" and number(12.5, "percent_points") == "12.5%"
    assert number(1234.5, "currency") == "1,234.50" and number(1234, "number") == "1,234"


def test_status_labels_and_timings(bodies):
    assert views.status_label("blocked") == ("Blocked by the SQL guard", "red")
    assert views.status_label("weird") == ("weird", "gray")
    assert "total" in views.timings_text(bodies["ask_bar"]) and "plan estimate" in views.timings_text(bodies["ask_bar"])


def test_schema_frames(bodies):
    schema = bodies["schema"]
    tables = views.tables_frame(schema)
    assert len(tables) == 8 and tables.loc[tables["Table"] == "calendar", "Rows"].item() == 731
    stores = next(t for t in schema["tables"] if t["name"] == "stores")
    cols = views.columns_frame(stores, schema["values"])
    assert "West" in cols.loc[cols["Column"] == "store_region", "Values"].item()
    assert len(views.metrics_frame(schema)) == len(schema["metrics"])
    assert len(views.relationships_frame(schema)) == len(schema["relationships"])
    assert views.row_counts_frame(schema).iloc[0]["Table"] == "order_items"


def test_history_and_eval_frames(bodies):
    items = bodies["history"]["items"]
    assert len(views.history_frame(items)) == len(items)
    assert views.status_counts(items)["Questions"].sum() == len(items)
    report = bodies["evaluation"]
    summary = views.eval_summary_frame(report)
    assert summary.loc[0, "Labelled set"] == "100.0%" and summary.loc[0, "Held-out paraphrases"] == "64.3%"
    assert set(views.gates_frame(report)["Passed"]) == {"yes"}
    assert views.difficulty_frame(report)["Questions"].sum() == 80
    assert len(views.results_frame(report["results"])) == len(report["results"])
    assert views.definitions_frame([]).empty and views.attempts_frame({}).empty
