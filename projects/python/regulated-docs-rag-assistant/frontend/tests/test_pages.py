# Every page run with streamlit.testing AppTest against the mocked API: the app shell, the ask
# page (answer with citation chips, and a refusal), search debug, evaluation and documents.
#
# Author: Animesh Kumar Dubey

import json

import httpx
import pytest
import respx
from streamlit.testing.v1 import AppTest

from .conftest import BASE, ROOT


def _texts(elements) -> list[str]:
    return [e.value for e in elements]


def test_app_shell_shows_api_status(api):
    at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert not at.exception
    assert "API up: 9 document versions, 71 chunks" in _texts(at.sidebar.success)


def test_app_shell_when_the_api_is_offline():
    with respx.mock(base_url=BASE) as mock:
        mock.get(path__regex=r".*").mock(side_effect=httpx.ConnectError("refused"))
        at = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert not at.exception
    assert "API offline" in _texts(at.sidebar.error)


def test_ask_shows_answer_and_citations(api, page):
    at = page("pages/ask.py")
    at.text_area(key="question").input("How often are high risk customers reviewed?")
    at.button[0].click().run()
    assert not at.exception
    assert any("every 12 months" in m for m in _texts(at.markdown))
    assert any("kyc-cdd-policy \u00a73.2" in p.proto.popover.label for p in at.get("popover"))
    assert any("Periodic review" in m for m in _texts(at.markdown))
    assert len(at.dataframe) == 2


def test_ask_shows_a_refusal_with_its_reason(api, bodies, page):
    api.post("/v1/ask").respond(json=bodies["ask_refused"])
    at = page("pages/ask.py")
    at.text_area(key="question").input("Should we refund this customer's disputed payment?")
    at.button[0].click().run()
    assert not at.exception
    assert any("REQUIRES_PROFESSIONAL_ADVICE" in w for w in _texts(at.warning))
    assert not at.get("popover")


def test_ask_says_how_many_sentences_were_removed(api, bodies, page):
    api.post("/v1/ask").respond(json=bodies["ask_answered"] | {"removed_sentences": 2})
    at = page("pages/ask.py")
    at.text_area(key="question").input("How often are high risk customers reviewed?")
    at.button[0].click().run()
    assert not at.exception and "2 sentences removed by the citation check." in _texts(at.info)


def test_ask_sends_the_as_of_date(api, page):
    import datetime

    at = page("pages/ask.py")
    at.text_area(key="question").input("How long were records kept?")
    at.checkbox(key="use_as_of").check()
    at.date_input(key="as_of").set_value(datetime.date(2024, 1, 1))
    at.button[0].click().run()
    asks = [c.request for c in api.calls if c.request.url.path == "/v1/ask"]
    assert json.loads(asks[-1].content)["as_of"] == "2024-01-01"


def test_search_debug_compares_ranks(api, page):
    at = page("pages/search.py")
    at.text_input(key="query").input("chargeback time limit")
    at.button[0].click().run()
    assert not at.exception
    assert len(at.dataframe) == 2
    assert sum(1 for c in api.calls if c.request.url.path == "/v1/search") == 3


def test_search_debug_without_the_embedding_service(api, bodies, page):
    note = "The embedding service could not be reached; these results are ranked by keywords only."
    asked = []

    def search(request):
        asked.append(json.loads(request.content)["mode"])
        if asked[-1] == "dense":
            return respx.MockResponse(503, json={"detail": "the embedding service could not be reached"})
        return respx.MockResponse(200, json=bodies["search_bm25"] | {"ranking_note": note})

    api.post("/v1/search").mock(side_effect=search)
    at = page("pages/search.py")
    at.text_input(key="query").input("chargeback time limit")
    at.button[0].click().run()
    assert not at.exception and note in _texts(at.warning) and asked == ["hybrid", "bm25"]
    assert len(at.dataframe) == 2 and not at.error


def test_evaluation_page(api, page):
    at = page("pages/evaluation.py")
    assert any("Press Run evaluation" in i for i in _texts(at.info))
    at.button[0].click().run()
    assert not at.exception
    labels = {m.label for m in at.metric}
    assert {"Refusal recall", "Hallucination (after check)", "Key-fact recall"} <= labels
    assert len(at.dataframe) == 2


def test_evaluation_page_api_error(api, page):
    api.post("/v1/eval/run").respond(401, json={"detail": "a valid X-API-Key header is required"})
    at = page("pages/evaluation.py")
    at.button[0].click().run()
    assert any("X-API-Key" in e for e in _texts(at.error))


def test_documents_page(api, page):
    at = page("pages/documents.py")
    assert not at.exception
    assert len(at.dataframe) >= 2


def test_documents_page_without_a_key_for_the_audit_log(api, page):
    api.get("/v1/audit").respond(401, json={"detail": "a valid X-API-Key header is required"})
    at = page("pages/documents.py")
    assert not at.exception and not at.error
    assert "The audit log needs an API key (sidebar)." in _texts(at.info)
    assert len(at.dataframe) >= 2  # the documents and the statistics are still shown


@pytest.mark.parametrize("typed, sent", [(None, "key-one"), ("typed-key", "typed-key")])
def test_one_key_of_the_configured_list_is_sent(api, page, monkeypatch, typed, sent):
    monkeypatch.setenv("REGRAG_API_KEY", "key-one, key-two")
    page("pages/documents.py", **({"api_key": typed} if typed else {}))
    audits = [c.request for c in api.calls if c.request.url.path == "/v1/audit"]
    assert audits[-1].headers["X-API-Key"] == sent
