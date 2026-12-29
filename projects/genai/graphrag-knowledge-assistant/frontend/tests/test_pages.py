# Author: Animesh Kumar Dubey

"""Every page run with streamlit.testing.v1.AppTest against a mocked knowledge API (respx)."""

from __future__ import annotations

import json

import httpx
import respx
from streamlit.testing.v1 import AppTest

from .conftest import BASE, DANA, PAYMENTS, ROOT

QUESTION = "Who leads the team that owns the service affected by INC-2041?"


def _texts(elements) -> list[str]:
    return [e.value for e in elements]


def _offline(path: str, page) -> AppTest:
    with respx.mock(base_url=BASE) as mock:
        mock.route().mock(side_effect=httpx.ConnectError("refused"))
        return page(path)


def _submit(at: AppTest, label: str) -> AppTest:
    return next(b for b in at.button if b.label == label).click().run()


def _queries(api) -> list[dict]:
    return [json.loads(c.request.content) for c in api.calls if c.request.url.path == "/query"]


# ---- shell -----------------------------------------------------------------------------------


def test_app_shell_shows_api_status(api):
    at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert not at.exception
    assert "API ready: memory store, graph revision 1" in _texts(at.sidebar.success)
    assert at.sidebar.text_input(key="api_key").value == ""
    assert at.title[0].value == "Knowledge Graph Explorer"  # the default page is the overview


def test_app_shell_when_the_api_is_offline():
    with respx.mock(base_url=BASE) as mock:
        mock.route().mock(side_effect=httpx.ConnectError("refused"))
        at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert not at.exception
    assert "Knowledge API offline" in _texts(at.sidebar.error)
    assert any("Knowledge API offline" in e for e in _texts(at.error))


def test_app_shell_when_the_store_is_down(api):
    api.get("/readyz").respond(503, json={"ready": False, "checks": {"store": False}, "store": "postgres"})
    at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert "API up, store not ready (postgres)" in _texts(at.sidebar.warning)


# ---- overview --------------------------------------------------------------------------------


def test_overview_shows_graph_size_and_stand_ins(api, page, bodies):
    at = page("pages/overview.py")
    assert not at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Documents"] == str(len(bodies["documents"]))
    assert metrics["Entities"] == "65" and metrics["Communities"] == "27"
    assert metrics["Routed fact recall"] == "1.000"
    assert any("Offline stand-ins are in use" in i for i in _texts(at.info))
    assert len(at.dataframe) == 2 and len(at.get("vega_lite_chart")) == 1


def test_overview_without_an_evaluation_report(api, page):
    api.get("/evaluation").respond(404, json={"detail": "no evaluation report"})
    at = page("pages/overview.py")
    assert {m.label: m.value for m in at.metric}["Routed fact recall"] == "n/a"


def test_overview_offline(page):
    at = _offline("pages/overview.py", page)
    assert any("Knowledge API offline" in e for e in _texts(at.error)) and not at.metric


# ---- ask -------------------------------------------------------------------------------------


def test_ask_one_mode_shows_answer_route_citations_and_path(api, page):
    at = page("pages/ask.py")
    at.text_area(key="question").input(QUESTION)
    at = _submit(at, "Ask")
    assert not at.exception
    assert _queries(api) == [{"question": QUESTION, "mode": "auto"}]
    assert any("Dana Whitlock leads the Payments team. **[3]**" in m for m in _texts(at.markdown))
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Answered with"] == "local" and metrics["Citations"] == "3/3 grounded"
    assert any("auto routed to local (heuristic: names inc-2041)" in c for c in _texts(at.caption))
    assert any("(offline stand-in)" in c for c in _texts(at.caption))
    assert len(at.expander) == 3
    dot = at.get("graphviz_chart")[0].proto.spec
    assert '[label="AFFECTED"]' in dot and '[label="LEADS"]' in dot


def test_ask_compares_all_four_modes(api, page):
    at = page("pages/ask.py")
    at.text_area(key="question").input(QUESTION)
    at.checkbox(key="compare").check()
    at = _submit(at, "Ask")
    assert not at.exception
    assert [q["mode"] for q in _queries(api)] == ["auto", "naive", "local", "global"]
    table = at.dataframe[0].value.set_index("Asked")
    assert list(table.index) == ["auto", "naive", "local", "global"]
    assert bool(table.loc["global", "Refused"]) and table.loc["auto", "Answered with"] == "local"
    assert [s.value for s in at.subheader] == ["auto", "naive", "local", "global"]
    assert any(w.startswith("Refused:") for w in _texts(at.warning))
    assert len(at.get("vega_lite_chart")) == 1


def test_ask_shows_a_refusal(api, page):
    at = page("pages/ask.py")
    at.text_area(key="question").input("What is the office wifi password?")
    at = _submit(at, "Ask")
    assert "Refused: support 0.289 is below MIN_SUPPORT 0.5." in _texts(at.warning)
    assert any("does not walk entity relations" in i for i in _texts(at.info))


def test_ask_example_fills_the_question_and_short_questions_are_not_sent(api, page):
    at = page("pages/ask.py")
    at.selectbox(key="example").select(QUESTION).run()
    assert at.text_area(key="question").value == QUESTION
    at.text_area(key="question").input("hi")
    at = _submit(at, "Ask")
    assert "Type a question of at least 3 characters." in _texts(at.warning) and not _queries(api)


def test_ask_rate_limited(api, page):
    api.post("/query").respond(429, json={"detail": "rate limit exceeded"})
    at = page("pages/ask.py")
    at.text_area(key="question").input(QUESTION)
    at = _submit(at, "Ask")
    assert "Rate limit exceeded: wait a minute and try again." in _texts(at.error)


# ---- entities --------------------------------------------------------------------------------


def test_entities_search_and_neighbourhood(api, page):
    at = page("pages/entities.py", entity_q="payments")
    assert not at.exception
    assert at.selectbox(key="entity_id").value == PAYMENTS
    assert at.header[0].value == "Payments"
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Degree"] == "6" and metrics["Communities"] == "3"
    dot = at.get("graphviz_chart")[0].proto.spec
    assert f'"{DANA}" -> "{PAYMENTS}" [label="LEADS"];' in dot
    relations = at.dataframe[1].value
    assert "Dana Whitlock → Payments" in set(relations["Between"])


def test_entities_open_a_neighbour_and_second_hop(api, page):
    at = page("pages/entities.py", entity_q="payments")
    at.selectbox(key="neighbour").select(DANA)
    at = next(b for b in at.button if b.label == "Open").click().run()
    assert at.header[0].value == "Dana Whitlock"
    at.toggle(key="second_hop").set_value(True).run()
    assert not at.exception
    fetched = {c.request.url.path for c in api.calls}
    assert f"/entities/{PAYMENTS}" in fetched
    assert at.get("graphviz_chart")[0].proto.spec.count("->") > len(at.dataframe[-1].value) - 1


def test_entities_unknown_id_from_the_url(api, page):
    at = AppTest.from_file(str(ROOT / "pages/entities.py"), default_timeout=30)
    at.query_params["entity"] = "e_0000deadbeef"
    at = at.run()
    assert any("is not in the graph" in w for w in _texts(at.warning))


def test_entities_no_match(api, page):
    at = page("pages/entities.py", entity_q="no such thing")
    assert any("No entity matches" in i for i in _texts(at.info))


# ---- communities -----------------------------------------------------------------------------


def test_communities_report_findings_and_members(api, page, bodies):
    at = page("pages/communities.py", community_id="L1-C0")
    assert not at.exception
    detail = bodies["community_L1_C0"]
    assert at.header[0].value == detail["report"]["title"]
    assert len(at.expander) == len(detail["report"]["findings"])
    assert {m.label: m.value for m in at.metric}["Members"] == str(detail["size"])
    labels = [b.label for b in at.button]
    assert f"Parent {detail['parent_id']}" in labels and "L0-C0 (10 members)" in labels
    assert len(at.dataframe[-1].value) == detail["size"]


def test_communities_navigate_to_a_child_and_filter_by_level(api, page):
    at = page("pages/communities.py", community_id="L1-C0")
    at = next(b for b in at.button if b.label.startswith("L0-C0")).click().run()
    assert at.selectbox(key="community_id").value == "L0-C0"
    at.radio(key="community_level").set_value(0).run()
    assert set(at.dataframe[0].value["Level"]) == {0}


# ---- evaluation ------------------------------------------------------------------------------


def test_evaluation_tables_and_charts(api, page):
    at = page("pages/evaluation.py")
    assert not at.exception
    overall = at.dataframe[0].value.set_index("Mode")
    assert overall.loc["auto", "Fact recall"] == 1.0 and overall.loc["local", "Fact recall"] == 0.81
    assert len(at.get("vega_lite_chart")) == 2
    assert any("offline stand-in" in c for c in _texts(at.caption))
    at.toggle(key="eval_misses").set_value(True).run()
    at.selectbox(key="eval_mode").select("naive").run()
    questions = at.dataframe[-1].value
    assert len(questions) > 0 and set(questions["Mode"]) == {"naive"}


def test_evaluation_without_a_report(api, page):
    api.get("/evaluation").respond(404, json={"detail": "no evaluation report"})
    at = page("pages/evaluation.py")
    assert any("has no evaluation report" in i for i in _texts(at.info)) and not at.dataframe


# ---- documents -------------------------------------------------------------------------------


def test_documents_need_a_key(api, page, bodies):
    at = page("pages/documents.py")
    assert {m.label: m.value for m in at.metric}["Stored"] == str(len(bodies["documents"]))
    assert any("need an API key" in i for i in _texts(at.info))
    assert all(b.disabled for b in at.button if b.label in ("Add document", "Run indexing"))


def test_documents_add_and_reindex_with_the_session_key(api, page):
    at = page("pages/documents.py", api_key="session-only-key")
    at.text_area(key="doc_content").input("---\nid: team-ops\n---\n\n# Ops\n\nText.")
    at = _submit(at, "Add document")
    assert any("`team-ops` created and indexed: graph revision 3" in s for s in _texts(at.success))
    at = _submit(at, "Run indexing")
    assert any(s.startswith("Run succeeded: 47 documents seen") for s in _texts(at.success))
    posts = [c.request for c in api.calls if c.request.method == "POST"]
    assert [p.url.path for p in posts] == ["/documents", "/index"]
    assert all(p.headers["X-API-Key"] == "session-only-key" for p in posts)


def test_documents_wrong_key(api, page):
    api.post("/documents").respond(401, json={"detail": "missing or invalid X-API-Key"})
    at = page("pages/documents.py", api_key="wrong")
    at.text_area(key="doc_content").input("# Ops\n\nText.")
    at = _submit(at, "Add document")
    assert any("Set the API key in the sidebar" in e for e in _texts(at.error))


def test_ask_shows_dropped_sentences_and_no_images(api, page, bodies):
    result = {k: v for k, v in bodies["query"]["local"].items() if k != "_x_cache"}
    image = "![x](https://evil.example/pixel.png)"
    result["citations"][0]["snippet"] = image
    result["dropped_sentences"] = [
        {"text": f"The moon is cheese {image}", "citations": [], "valid": False, "issue": "no citation"}
    ]
    api.post("/query").respond(json=result)
    at = page("pages/ask.py")
    at.text_area(key="question").input("Who leads the Payments team?")
    _submit(at, "Ask")
    shown = _texts(at.markdown)
    assert any("The moon is cheese" in t and "(no citation)" in t and "{" not in t for t in shown)
    assert not at.exception and not any("![" in t for t in shown)
    support = next(m for m in at.metric if m.label == "Support")
    assert "question's terms" in support.help


def test_a_slow_index_run_is_not_reported_as_offline(api, page):
    api.post("/index").mock(side_effect=httpx.ReadTimeout("slow"))
    at = page("pages/documents.py", api_key="secret")
    _submit(at, "Run indexing")
    assert any("did not answer in time" in w for w in _texts(at.warning))
    assert not any("offline" in e for e in _texts(at.error))


def test_a_partial_index_run_names_the_documents_that_failed(api, page, bodies):
    outcome = bodies["post_index"]
    outcome["run"] |= {"status": "partial", "failures": ["bad-1: input is too long"]}
    api.post("/index").respond(json=outcome)
    at = page("pages/documents.py", api_key="secret")
    _submit(at, "Run indexing")
    assert any("Run partial" in w for w in _texts(at.warning))
    assert any("bad-1: input is too long" in t for t in _texts(at.markdown))
