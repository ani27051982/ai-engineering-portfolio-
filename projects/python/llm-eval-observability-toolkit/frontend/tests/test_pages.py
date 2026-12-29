# Every page run with streamlit.testing.v1.AppTest against a mocked llmobs API (respx).
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import httpx
import respx
from streamlit.testing.v1 import AppTest

from .conftest import BASE, ERROR_TRACE, ROOT, mock_api


def _texts(elements) -> list[str]:
    return [e.value for e in elements]


def _offline(path: str, page) -> AppTest:
    with respx.mock(base_url=BASE) as mock:
        mock.get(path__regex=r".*").mock(side_effect=httpx.ConnectError("refused"))
        return page(path)


# ---- shell ---------------------------------------------------------------------------------------


def test_app_shell_shows_api_status(api):
    at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert not at.exception
    assert "API ready: store memory, Kafka off (in-process bus)" in _texts(at.sidebar.success)
    assert at.title[0].value == "Overview"


def test_app_shell_when_the_api_is_offline():
    with respx.mock(base_url=BASE) as mock:
        mock.get(path__regex=r".*").mock(side_effect=httpx.ConnectError("refused"))
        at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert not at.exception
    assert "llmobs API offline" in _texts(at.sidebar.error)


def test_app_shell_when_not_ready():
    with respx.mock(base_url=BASE, assert_all_called=False) as mock:
        mock.get("/readyz").respond(503, json={"status": "not ready", "checks": {"store": False}})
        mock.get(path__regex=r".*").respond(json={"groups": [], "start": "", "end": ""})
        at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert any("not ready" in w for w in _texts(at.sidebar.warning))


# ---- overview ------------------------------------------------------------------------------------


def test_overview_shows_totals_and_tables(api, page, bodies):
    at = page("pages/overview.py")
    assert not at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Requests"] == str(sum(g["requests"] for g in bodies["summary_1h_model"]["groups"]))
    assert set(metrics) == {"Requests", "Error rate", "Worst p95", "Cost", "Eval pass rate"}
    assert len(at.dataframe) == 2
    assert len(at.get("vega_lite_chart")) == 1


def test_overview_group_by_route_queries_the_api(api, page):
    at = page("pages/overview.py", group_by="route", window="1h")
    assert not at.exception
    params = api.calls.last.request.url.params
    assert params["group_by"] == "route" and params["window"] == "1h"
    assert set(at.dataframe[0].value["group"]) == {"extract.invoice", "rag.answer", "support.answer"}


def test_overview_with_an_empty_window(page):
    with respx.mock(base_url=BASE) as mock:
        mock.get("/v1/metrics/summary").respond(
            json={"window": "5m", "group_by": "model", "start": "a", "end": "b", "groups": []}
        )
        at = page("pages/overview.py")
    assert not at.exception
    assert any("No llm spans" in i for i in _texts(at.info))


def test_overview_offline(page):
    at = _offline("pages/overview.py", page)
    assert not at.exception
    assert any("llmobs API offline" in e for e in _texts(at.error))


def test_overview_says_how_many_requests_have_no_price(page, bodies):
    bodies["summary_1h_model"]["groups"][0]["unpriced_requests"] = 7
    with respx.mock(base_url=BASE, assert_all_called=False) as mock:
        mock_api(mock, bodies)
        at = page("pages/overview.py")
    assert not at.exception
    assert any("7 request(s)" in w and "not in the cost" in w for w in _texts(at.warning))


# ---- traces --------------------------------------------------------------------------------------


def test_traces_lists_and_opens_the_first_trace(api, page, bodies):
    at = page("pages/traces.py")
    assert not at.exception
    assert len(at.dataframe[0].value) == len(bodies["traces"]["traces"])
    assert at.subheader[0].value == f"Trace {bodies['trace_support']['trace_id']}"
    assert {m.label: m.value for m in at.metric}["Status"] == "OK"
    assert len(at.dataframe[1].value) == 5  # the llm span's evaluator results


def test_a_span_name_is_shown_as_text_not_as_markdown(page, bodies):
    name = "![x](https://pictures.example/a.png)"
    bodies["trace_support"]["spans"][0]["name"] = name
    with respx.mock(base_url=BASE, assert_all_called=False) as mock:
        mock_api(mock, bodies)
        at = page("pages/traces.py")
    assert not at.exception
    assert not any(name in m for m in _texts(at.markdown))
    assert any(name in t for t in _texts(at.text))


def test_traces_error_filter_opens_an_error_trace(api, page):
    at = page("pages/traces.py", status="ERROR")
    assert not at.exception
    assert api.calls[0].request.url.params["status"] == "ERROR"
    assert at.subheader[0].value == f"Trace {ERROR_TRACE}"
    assert {m.label: m.value for m in at.metric}["Status"] == "ERROR"
    assert any("not sampled" in c or "failed" in c for c in _texts(at.caption))


def test_traces_with_no_match(page):
    with respx.mock(base_url=BASE) as mock:
        mock.get("/v1/traces").respond(json={"traces": []})
        at = page("pages/traces.py", route="rag.answer")
    assert not at.exception
    assert "No trace matches these filters." in _texts(at.info)


def test_traces_missing_trace_shows_the_error(page, bodies):
    with respx.mock(base_url=BASE) as mock:
        mock.get("/v1/traces").respond(json=bodies["traces"])
        mock.get(path__regex=r"^/v1/traces/.+$").respond(404, json={"detail": "trace not found"})
        at = page("pages/traces.py")
    assert not at.exception
    assert any("trace not found" in e for e in _texts(at.error))


# ---- alerts --------------------------------------------------------------------------------------


def test_alerts_all_resolved(api, page):
    at = page("pages/alerts.py")
    assert not at.exception
    assert "Nothing is firing." in _texts(at.success)
    assert len(at.dataframe[0].value) == 5


def test_alerts_firing_banner(page, bodies):
    bodies["alerts"]["alerts"][2]["state"] = "firing"
    with respx.mock(base_url=BASE, assert_all_called=False) as mock:
        mock_api(mock, bodies)
        at = page("pages/alerts.py", state="firing")
    assert not at.exception
    assert _texts(at.error) == ["1 alert(s) firing: support-p95-latency"]
    assert len(at.dataframe[0].value) == 1


def test_alerts_empty_state(api, page):
    at = page("pages/alerts.py", state="pending")
    assert not at.exception
    assert "No alerts in this state." in _texts(at.info)


# ---- offline runs --------------------------------------------------------------------------------


def test_offline_default_compare_passes_lite_v2(api, page):
    at = page("pages/offline.py")
    assert not at.exception
    assert at.selectbox(key="baseline").value == "offline-pro"
    assert at.selectbox(key="candidate").value == "offline-lite-v2"
    assert _texts(at.success) == ["Gate PASS: offline-lite-v2 does not regress against offline-pro"]


def test_offline_bad_candidate_fails_the_gate(api, page):
    at = page("pages/offline.py", candidate="offline-lite")
    assert not at.exception
    assert _texts(at.error) == ["Gate FAIL: pass_rate, evaluator:json_schema"]
    checks = at.dataframe[1].value
    assert set(checks.loc[checks["result"] == "FAIL", "check"]) == {"pass_rate", "evaluator:json_schema"}
    assert len(at.dataframe) == 4


def test_offline_with_no_runs(page):
    with respx.mock(base_url=BASE) as mock:
        mock.get("/v1/offline/runs").respond(json={"runs": []})
        at = page("pages/offline.py")
    assert not at.exception
    assert any("No offline runs stored" in i for i in _texts(at.info))


def test_offline_api_down(page):
    at = _offline("pages/offline.py", page)
    assert any("llmobs API offline" in e for e in _texts(at.error))
