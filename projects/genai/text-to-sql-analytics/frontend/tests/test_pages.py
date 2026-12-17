# Author: Animesh Kumar Dubey

"""Every page run with streamlit.testing.v1.AppTest against a mocked analytics API (respx)."""

from __future__ import annotations

import json

import httpx
import respx
from streamlit.testing.v1 import AppTest

from .conftest import BASE, ROOT


def _texts(elements) -> list[str]:
    return [e.value for e in elements]


def _offline(path: str, page) -> AppTest:
    with respx.mock(base_url=BASE) as mock:
        mock.route().mock(side_effect=httpx.ConnectError("refused"))
        return page(path)


def _ask(at: AppTest, question: str) -> AppTest:
    at.text_area[0].input(question)
    return next(b for b in at.button if b.label == "Ask").click().run()


# ---- shell -----------------------------------------------------------------------------------


def test_app_shell_shows_api_status(api):
    at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert not at.exception
    assert "API ready: duckdb warehouse, stand-in-rules (stand-in)" in _texts(at.sidebar.success)
    assert at.sidebar.text_input(key="api_key").value == ""
    assert at.title[0].value == "SQL Analyst"


def test_app_shell_when_the_api_is_offline():
    with respx.mock(base_url=BASE) as mock:
        mock.route().mock(side_effect=httpx.ConnectError("refused"))
        at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert not at.exception
    assert "Analytics API offline" in _texts(at.sidebar.error)
    assert any("Analytics API offline" in e for e in _texts(at.error))


def test_app_shell_when_not_ready(api):
    api.get("/readyz").respond(503, json={"ready": False, "checks": {"warehouse": False, "store": True}})
    at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert "API up, not ready (warehouse)" in _texts(at.sidebar.warning)


# ---- overview --------------------------------------------------------------------------------


def test_overview(api, page):
    at = page("pages/overview.py")
    assert not at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Orders"] == "27,486" and metrics["Execution accuracy"] == "100.0%"
    assert any("offline stand-in" in i for i in _texts(at.info))
    assert len(at.dataframe) == 1 and len(at.get("vega_lite_chart")) == 1


def test_overview_without_evaluation(api, page):
    api.get("/evaluation").respond(404, json={"detail": "no evaluation has been run yet"})
    at = page("pages/overview.py")
    assert {m.label: m.value for m in at.metric}["Execution accuracy"] == "n/a"


def test_overview_offline(page):
    at = _offline("pages/overview.py", page)
    assert not at.exception and any("Analytics API offline" in e for e in _texts(at.error))


# ---- ask ---------------------------------------------------------------------------------------


def test_ask_empty_state(api, page):
    at = page("pages/ask.py")
    assert not at.exception
    assert any("Ask a question to see" in i for i in _texts(at.info))


def test_ask_answers_with_sql_table_chart_and_definitions(api, page):
    at = _ask(page("pages/ask.py", user_id="alice"), "Net revenue by store region in 2025")
    assert not at.exception
    assert any("4 rows" in m for m in _texts(at.markdown))
    assert any("offline stand-in" in c for c in _texts(at.caption))
    assert at.code[0].language == "sql" and "SELECT" in at.code[0].value
    assert len(at.get("vega_lite_chart")) == 1
    assert len(at.dataframe) >= 2  # result + definitions
    asked = next(c for c in api.calls if c.request.url.path == "/ask").request
    assert asked.headers["X-User-Id"] == "alice"
    assert json.loads(asked.content) == {"question": "Net revenue by store region in 2025"}


def test_ask_single_number(api, page):
    at = _ask(page("pages/ask.py"), "What was total net revenue in 2024?")
    assert not at.exception and len(at.metric) == 1 and not at.get("vega_lite_chart")


def test_ask_refused(api, page):
    at = _ask(page("pages/ask.py"), "What is the average salary of store employees?")
    assert not at.exception
    assert any("no employee" in m for m in _texts(at.markdown))
    assert not at.dataframe and not at.code


def test_ask_with_region_shows_the_rewrite(api, page):
    at = _ask(page("pages/ask.py", tenant="West"), "Net revenue by store region in 2025")
    assert [c.request.headers.get("X-Tenant") for c in api.calls if c.request.url.path == "/ask"] == ["West"]
    assert any("'West'" in c.value for c in at.code)


def test_ask_validation_and_errors(api, page):
    at = _ask(page("pages/ask.py"), "x")
    assert any("at least three characters" in w for w in _texts(at.warning))
    api.post("/ask").respond(429, json={"detail": "rate limit exceeded"}, headers={"Retry-After": "30"})
    at = _ask(page("pages/ask.py"), "Net revenue by store region in 2025")
    assert any("Rate limit exceeded" in e for e in _texts(at.error))


def test_feedback_buttons(api, page):
    at = _ask(page("pages/ask.py", user_id="alice"), "Net revenue by store region in 2025")
    at = next(b for b in at.button if b.label == "Correct").click().run()
    assert not at.exception
    assert any("feedback was recorded" in s for s in _texts(at.success))
    sent = [json.loads(c.request.content) for c in api.calls if c.request.url.path == "/feedback"]
    assert sent[0]["rating"] == "up" and len(sent[0]["query_id"]) == 32


def test_feedback_error_is_shown(api, page):
    api.post("/feedback").respond(403, json={"detail": "feedback can only be given on your own questions"})
    at = _ask(page("pages/ask.py"), "Net revenue by store region in 2025")
    at = next(b for b in at.button if b.label == "Wrong").click().run()
    assert any("your own questions" in e for e in _texts(at.error))


# ---- history, schema, evaluation ----------------------------------------------------------------


def test_history(api, page, bodies):
    at = page("pages/history.py", user_id="analyst")
    assert not at.exception
    assert {m.label: m.value for m in at.metric}["Questions"] == str(len(bodies["history"]["items"]))
    assert at.code and at.code[0].language == "sql"
    assert api.calls.last.request.headers["X-User-Id"] == "analyst" or any(
        c.request.headers.get("X-User-Id") == "analyst" for c in api.calls
    )


def test_history_empty(api, page):
    api.get("/history").respond(json={"user_id": "nobody", "items": []})
    at = page("pages/history.py")
    assert any("No questions yet" in i for i in _texts(at.info))


def test_schema_explorer(api, page):
    at = page("pages/schema.py")
    assert not at.exception
    assert len(at.tabs) == 4
    at.selectbox[0].select("stores").run()
    assert any("Region scoped" in c for c in _texts(at.caption))


def test_evaluation_page(api, page):
    at = page("pages/evaluation.py")
    assert not at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Held-out accuracy"] == "64.3%" and metrics["Gates"] == "passed"
    assert any("offline stand-in" in w for w in _texts(at.warning))
    at.toggle[0].set_value(True).run()
    assert not at.exception


def test_evaluation_not_run(api, page):
    api.get("/evaluation").respond(404, json={"detail": "no evaluation has been run yet"})
    at = page("pages/evaluation.py")
    assert any("No evaluation has been run yet" in i for i in _texts(at.info))
