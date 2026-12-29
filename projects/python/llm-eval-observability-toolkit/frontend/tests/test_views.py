# The pure table and chart builders in obs_ui.views, checked against the captured API bodies.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

from obs_ui import views


def test_totals_add_up_the_groups(bodies):
    summary = bodies["summary_1d_route"]
    t = views.totals(summary)
    assert t["requests"] == sum(g["requests"] for g in summary["groups"])
    assert t["errors"] == sum(g["errors"] for g in summary["groups"])
    assert t["worst_p95_ms"] == max(g["latency_ms"]["p95"] for g in summary["groups"])
    assert 0.0 <= t["eval_pass_rate"] <= 1.0


def test_totals_of_an_empty_window():
    t = views.totals({"groups": []})
    assert t == {
        "requests": 0,
        "errors": 0,
        "error_rate": 0.0,
        "cost_usd": None,
        "unpriced_requests": 0,
        "worst_p95_ms": None,
        "eval_pass_rate": None,
    }


def test_overall_pass_rate_weights_by_count():
    evals = {"a": {"total": 3, "passed": 3}, "b": {"total": 1, "passed": 0}}
    assert views.overall_pass_rate(evals) == 0.75
    assert views.overall_pass_rate({}) is None


def test_summary_and_eval_matrix(bodies):
    summary = bodies["summary_1h_model"]
    frame = views.summary_frame(summary)
    assert list(frame["group"]) == [g["key"] for g in summary["groups"]]
    assert {"p95 ms", "cost USD", "eval pass rate"} <= set(frame.columns)
    matrix = views.eval_matrix(summary)
    assert len(matrix) == sum(len(g["evals"]) for g in summary["groups"])
    assert views.eval_matrix({"groups": []}).empty


def test_waterfall_keeps_order_and_depth(bodies):
    trace = bodies["trace_support"]
    frame = views.waterfall_frame(trace)
    assert list(frame["order"]) == list(range(len(trace["spans"])))
    assert frame.iloc[0]["span"] == "agent support-bot"
    assert frame.iloc[-1]["span"].startswith("· ")
    assert all(frame["end ms"] >= frame["start ms"])
    spec = views.waterfall_chart(trace).to_dict()
    assert spec["mark"]["type"] == "bar" and spec["encoding"]["x2"]["field"] == "end ms"


def test_evals_frame_lists_span_results(bodies):
    frame = views.evals_frame(bodies["trace_support"])
    assert set(frame["span"]) == {"chat standin-pro"}
    assert len(frame) == 5
    assert views.evals_frame(bodies["trace_error"]).empty


def test_alerts_and_runs_frames(bodies):
    alerts = views.alerts_frame(bodies["alerts"]["alerts"])
    assert set(alerts["state"]) == {"resolved"} and len(alerts) == 5
    runs = views.runs_frame(bodies["runs"]["runs"])
    assert list(runs["run"]) == ["offline-lite-v2", "offline-lite", "offline-pro"]
    assert runs.iloc[2]["items passed"] == "48/48"


def test_checks_frame_marks_failures(bodies):
    frame = views.checks_frame(bodies["compare_bad"])
    failed = set(frame.loc[frame["result"] == "FAIL", "check"])
    assert failed == set(bodies["compare_bad"]["failures"])
    assert set(views.checks_frame(bodies["compare_good"])["result"]) == {"pass"}


def test_failed_items_skip_latency_and_passing_items(bodies):
    report = bodies["run_lite"]
    frame = views.failed_items_frame(report)
    assert len(frame) == sum(1 for i in report["items"] if not i["passed"])
    assert "latency_slo" not in ", ".join(frame["failed evaluators"])
    assert all(len(c) <= 160 for c in frame["completion"])


def test_traces_frame(bodies):
    frame = views.traces_frame(bodies["traces_error"]["traces"])
    assert set(frame["status"]) == {"ERROR"} and set(frame["app"]) == {"invoice-extractor"}


def test_two_spans_with_the_same_name_get_a_row_each(bodies):
    trace = bodies["trace_support"]
    tool = next(s for s in trace["spans"] if s["kind"] == "tool")
    trace["spans"].insert(2, tool | {"span_id": "f" * 16, "offset_ms": tool["offset_ms"] + 5})
    frame = views.waterfall_frame(trace)
    assert frame["span"].is_unique and frame.iloc[2]["span"] == frame.iloc[1]["span"] + " (2)"


def test_unpriced_requests_are_shown():
    group = {
        "key": "mystery",
        "requests": 3,
        "errors": 0,
        "error_rate": 0.0,
        "latency_ms": {"p50": 1.0, "p95": 1.0, "p99": 1.0},
        "input_tokens": 1,
        "output_tokens": 1,
        "cost_usd": 0.5,
        "unpriced_requests": 2,
        "evals": {},
    }
    summary = {"groups": [group, group | {"key": "other", "unpriced_requests": 0}]}
    assert list(views.summary_frame(summary)["unpriced"]) == [2, 0]
    assert views.totals(summary)["unpriced_requests"] == 2


def test_a_report_without_numbers_does_not_hide_the_other_runs(bodies):
    runs = [
        *bodies["runs"]["runs"],
        {"run_id": "bare", "model": "m", "created_at": "2026-12-01T00:00:00Z", "summary": {}},
    ]
    frame = views.runs_frame(runs).set_index("run")
    assert frame.loc["bare", "items passed"] == "?/?" and frame.loc["offline-pro", "items passed"] == "48/48"


def test_a_run_id_is_not_read_as_markdown():
    assert views.plain("![x](https://pictures.example/a.png)") == "!\\[x](https://pictures.example/a.png)"
    assert views.plain("offline-lite-v2") == "offline-lite-v2"
