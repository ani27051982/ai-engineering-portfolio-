# Author: Animesh Kumar Dubey

"""The table and label helpers, on the captured API bodies."""

from __future__ import annotations

from eval_ui import views


def test_labels():
    assert views.percent(0.3333) == "33.3%" and views.percent(None) == "n/a"
    assert views.score(4.1667) == "4.17" and views.score(None) == "n/a"
    assert views.gate_label(None) == "not evaluated"
    assert views.gate_label({"evaluated": True, "passed": False}) == "FAIL"
    assert views.gate_label({"evaluated": True, "passed": True}) == "pass"
    assert views.short_sha("0123456789abcdef") == "01234567" and views.short_sha(None) == ""


def test_run_label_and_runs_table(bodies):
    run = bodies["runs"][0]
    assert views.run_label(run).startswith(f"{run['run_id']} | {run['target']} | ")
    table = views.runs_table(bodies["runs"])
    assert list(table["gate"]) == ["FAIL", "pass"]
    assert str(table["completed_at"].dtype).startswith("datetime64")
    assert views.runs_table([]).empty


def test_latest_per_agent_keeps_newest_first(bodies):
    runs = bodies["runs"] + [dict(bodies["runs"][1], run_id="older-demo")]
    assert [r["run_id"] for r in views.latest_per_agent(runs)] == ["regressed", "demo"]


def test_cases_table_puts_failing_critical_cases_first(bodies):
    table = views.cases_table(bodies["run_regressed"]["cases"])
    assert table.iloc[0]["status"] == "fail" and bool(table.iloc[0]["critical"])
    assert table.iloc[0]["trials passed"].endswith("/3")
    assert views.cases_table([]).empty


def test_by_tag_checks_judge_and_tool_tables(bodies):
    tags = views.by_tag_table(bodies["run_demo"]["summary"])
    assert "refunds" in set(tags["tag"]) and (tags["pass_rate"] == 1.0).all()
    trials = bodies["case"]["trials"]
    checks = views.checks_table(trials)
    assert len(checks) == 9 and set(checks["check"]) == {"tool_called", "contains", "not_contains"}
    assert not checks["passed"].all()
    judge = views.judge_table(trials)
    assert len(judge) == 3 and judge["score"].notna().all()
    assert list(views.tool_calls(trials[0]["trace"])["tool"]) == ["lookup_order"]


def test_trend_frames(bodies):
    trend = views.trend_frame(bodies["trend"]["points"])
    assert list(trend["target"]) == ["demo", "demo-regressed"] and list(trend["gate"]) == ["pass", "FAIL"]
    assert views.trend_frame([]).empty
    cases = views.case_trend_frame(bodies["case_trend_all"])
    assert cases["run"].iloc[0].startswith("1. ")
    assert "status-shipped (critical)" in set(cases["case"])
    assert "status-shipped" in views.unstable_cases(cases)
    assert views.unstable_cases(views.case_trend_frame([])) == []


def test_diff_and_metrics_tables(bodies):
    table = views.diff_table(bodies["diff"]["rows"], changed_only=True)
    assert table.iloc[0]["verdict"] == "REGRESSED (critical)"
    assert "unchanged" not in set(table["verdict"])
    assert len(views.diff_table(bodies["diff"]["rows"])) == len(bodies["diff"]["rows"])
    metrics = views.metrics_table(bodies["diff"]["metrics"])
    assert list(metrics.columns) == ["metric", "baseline", "current", "change", "limit", "ok"]
    assert not metrics["ok"].all()
