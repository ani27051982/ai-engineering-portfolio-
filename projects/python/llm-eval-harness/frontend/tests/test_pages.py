# Author: Animesh Kumar Dubey

"""Every page run with streamlit.testing.v1.AppTest against a mocked eval API (respx)."""

from __future__ import annotations

import httpx
import respx
from streamlit.testing.v1 import AppTest

from .conftest import BASE, ROOT


def _texts(elements) -> list[str]:
    return [e.value for e in elements]


def _charts(at: AppTest) -> list:
    return at.get("vega_lite_chart")


def _offline(path: str, page) -> AppTest:
    with respx.mock(base_url=BASE) as mock:
        mock.get(path__regex=r".*").mock(side_effect=httpx.ConnectError("refused"))
        return page(path)


# ---- shell -----------------------------------------------------------------------------------


def test_app_shell_shows_api_status(api):
    at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert not at.exception
    assert "API up: 2 runs (reports)" in _texts(at.sidebar.success)
    assert at.sidebar.text_input(key="api_token").value == ""


def test_app_shell_when_the_api_is_offline():
    with respx.mock(base_url=BASE) as mock:
        mock.get(path__regex=r".*").mock(side_effect=httpx.ConnectError("refused"))
        at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert not at.exception
    assert "Eval API offline" in _texts(at.sidebar.error)
    assert any("Eval API offline" in e for e in _texts(at.error))


def test_app_shell_when_the_store_is_down(api):
    api.get("/health").respond(503, json={"status": "unavailable", "source": "postgres", "detail": "down"})
    at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert "API up, run history unavailable (postgres)" in _texts(at.sidebar.warning)


def test_token_from_the_session_is_sent(api):
    at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30)
    at.session_state["api_token"] = "session-only-token"
    at.run()
    assert api.calls.last.request.headers["X-API-Token"] == "session-only-token"


# ---- overview --------------------------------------------------------------------------------


def test_overview_shows_latest_gate_per_agent(api, page):
    at = page("pages/overview.py")
    assert not at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Runs"] == "2" and metrics["Agents"] == "2" and metrics["Failing gates (latest)"] == "1"
    assert any(e.startswith("Gate failed") for e in _texts(at.error))
    assert "Gate passed" in _texts(at.success)
    assert any("critical case status-shipped" in m for m in _texts(at.markdown))
    assert len(at.dataframe) == 1


def test_overview_counts_the_whole_history_and_names_the_newest_runs(api, page, bodies):
    api.get("/runs").respond(json=[dict(bodies["runs"][0], run_id=f"r{i}") for i in range(200)])
    api.get("/suites").respond(json=[dict(bodies["suites"][0], runs=740)])
    at = page("pages/overview.py")
    assert not at.exception
    assert {m.label: m.value for m in at.metric}["Runs"] == "740"
    assert "Suites, agents and gates are those of the newest 200 runs." in _texts(at.caption)


def test_overview_without_runs(api, page):
    api.get("/runs").respond(json=[])
    at = page("pages/overview.py")
    assert any("No runs in the history yet" in i for i in _texts(at.info))


def test_overview_offline(page):
    at = _offline("pages/overview.py", page)
    assert any("Eval API offline" in e for e in _texts(at.error)) and not at.metric


def test_overview_unauthorised(api, page):
    api.get("/runs").respond(401, json={"detail": "missing or wrong X-API-Token"})
    at = page("pages/overview.py")
    assert any("rejected the token" in e for e in _texts(at.error))


# ---- runs and cases --------------------------------------------------------------------------


def test_runs_page_shows_run_gate_cases_and_trials(api, page):
    at = page("pages/runs.py")
    assert not at.exception
    assert at.selectbox(key="run_id").value == "regressed"
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Pass rate"] == "33.3%" and metrics["Trials passed"] == "18/54"
    assert any(e.startswith("Failed against baseline file") for e in _texts(at.error))
    assert len(_charts(at)) == 1  # pass rate by tag
    assert at.selectbox(key="case_id").value == "status-shipped"  # failing critical cases first
    assert len(at.expander) == 3
    assert "**Judge rubric**" in _texts(at.markdown)
    assert any(r.request.url.path == "/runs/regressed/cases/status-shipped" for r in api.calls)


def test_runs_page_switches_run_and_filters_cases(api, page):
    at = page("pages/runs.py")
    at.selectbox(key="run_id").set_value("demo").run()
    assert any(s.startswith("Passed against") for s in _texts(at.success))
    at.pills(key="case_status").set_value(["fail"]).run()
    assert "No cases with the selected status." in _texts(at.info)


def test_runs_page_says_what_was_not_measured(api, page, bodies):
    summary = dict(
        bodies["run_regressed"]["summary"],
        trial_errors=3,
        judge_errors=1,
        latency_ms={"p50": None, "p95": None},
        by_tag={},
    )
    api.get("/runs/regressed").respond(json=dict(bodies["run_regressed"], summary=summary))
    at = page("pages/runs.py")
    assert not at.exception
    assert {m.label: m.value for m in at.metric}["Latency p50 / p95 ms"] == "n/a / n/a"
    assert any("3 trial(s) without a result, 1 that the judge" in w for w in _texts(at.warning))
    assert "No tag figures are stored for this run." in _texts(at.info)


def test_runs_page_offline(page):
    at = _offline("pages/runs.py", page)
    assert any("Eval API offline" in e for e in _texts(at.error))


def test_runs_page_missing_run(api, page):
    api.get("/runs/regressed").respond(404, json={"detail": "no completed run 'regressed'"})
    at = page("pages/runs.py")
    assert any("no completed run" in e for e in _texts(at.error))


# ---- suites ----------------------------------------------------------------------------------


def test_suites_page(api, page):
    at = page("pages/suites.py")
    assert not at.exception
    assert len(at.dataframe) == 2  # suite list and case definitions
    labels = {m.label: m.delta for m in at.metric}
    assert labels == {"demo-regressed": "gate FAIL", "demo": "gate pass"}


def test_suites_page_without_suites(api, page):
    api.get("/suites").respond(json=[])
    at = page("pages/suites.py")
    assert any("lists no suites" in i for i in _texts(at.info))


# ---- trends ----------------------------------------------------------------------------------


def test_trends_page_draws_pass_rate_judge_and_case_charts(api, page):
    at = page("pages/trends.py")
    assert not at.exception
    assert len(_charts(at)) == 3
    assert at.toggle(key="case_trend_changed").value is True
    trend_call = next(c for c in api.calls if c.request.url.path == "/trends")
    assert trend_call.request.url.params["last"] == "50"
    at.selectbox(key="case_trend_target").set_value("demo-regressed").run()
    assert api.calls.last.request.url.params["target"] == "demo-regressed"
    assert at.toggle(key="case_trend_changed").value is True  # kept from the session
    assert "Every case had the same pass rate in each of these runs." in _texts(at.success)


def test_trends_page_case_filter_and_no_change(api, page, bodies):
    stable = [dict(r, pass_rate=1.0) for r in bodies["case_trend_all"]]
    api.get("/trends/cases").respond(json=stable)
    at = page("pages/trends.py")
    assert at.toggle(key="case_trend_changed").value is False
    at.toggle(key="case_trend_changed").set_value(True).run()
    assert "Every case had the same pass rate in each of these runs." in _texts(at.success)


def test_trends_page_without_runs(api, page, bodies):
    api.get("/suites").respond(json=[dict(s, runs=0) for s in bodies["suites"]])
    at = page("pages/trends.py")
    assert any("No runs yet" in i for i in _texts(at.info))


# ---- regression diff -------------------------------------------------------------------------


def test_diff_page_flags_the_regression(api, page):
    at = page("pages/diff.py")
    assert not at.exception
    assert (
        at.selectbox(key="diff_base").value == "demo" and at.selectbox(key="diff_head").value == "regressed"
    )
    assert any(e.startswith("Gate fails") for e in _texts(at.error))
    assert len(at.dataframe) == 2
    call = next(c for c in api.calls if c.request.url.path == "/diff")
    assert dict(call.request.url.params) == {
        "base": "demo",
        "head": "regressed",
        "max_pass_rate_drop": "0.05",
        "max_judge_drop": "0.25",
    }


def test_diff_page_sends_thresholds_and_shows_a_pass(api, page, bodies):
    passing = dict(
        bodies["diff"],
        passed=True,
        failures=[],
        rows=[dict(r, verdict="unchanged") for r in bodies["diff"]["rows"]],
    )
    api.get("/diff").respond(json=passing)
    at = page("pages/diff.py")
    at.number_input(key="diff_max_pr").set_value(0.5).run()
    assert any(s.startswith("Gate passes") for s in _texts(at.success))
    assert "No case changed between these runs." in _texts(at.info)
    assert api.calls.last.request.url.params["max_pass_rate_drop"] == "0.5"


def test_diff_page_needs_two_runs(api, page, bodies):
    api.get("/runs").respond(json=bodies["runs"][:1])
    at = page("pages/diff.py")
    assert any("a diff needs two" in i for i in _texts(at.info))
