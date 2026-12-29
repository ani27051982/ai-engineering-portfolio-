# Tests for the HTTP client against a mocked API: request shapes, the API key header, and errors.
#
# Author: Animesh Kumar Dubey

import json

import httpx
import pytest
import respx

from rag_ui.client import ApiError, RagClient

from .conftest import BASE


def test_ask_sends_optional_fields_only_when_set(api, bodies):
    c = RagClient(BASE)
    assert c.ask("q")["request_id"] == bodies["ask_answered"]["request_id"]
    assert json.loads(api.calls.last.request.content) == {"question": "q"}
    c.ask("q", "2024-01-01", "bm25")
    assert json.loads(api.calls.last.request.content) == {"question": "q", "as_of": "2024-01-01", "mode": "bm25"}


def test_api_key_header_and_paths(api):
    c = RagClient(BASE, "secret")
    c.run_eval("degraded")
    req = api.calls.last.request
    assert req.headers["X-API-Key"] == "secret" and json.loads(req.content)["config"] == "degraded"
    c.section("kyc-cdd-policy", "3.1", "3.2")
    assert api.calls.last.request.url.path == "/v1/documents/kyc-cdd-policy/versions/3.1/sections/3.2"
    c.documents(None)
    assert "as_of" not in str(api.calls.last.request.url)


def test_errors_carry_status_and_detail():
    with respx.mock(base_url=BASE) as mock:
        mock.post("/v1/ask").respond(429, json={"detail": "rate limit exceeded"})
        mock.get("/healthz").mock(side_effect=httpx.ConnectError("refused"))
        c = RagClient(BASE)
        with pytest.raises(ApiError) as e:
            c.ask("q")
        assert e.value.status_code == 429 and e.value.detail == "rate limit exceeded"
        with pytest.raises(ApiError) as e:
            c.health()
        assert e.value.unreachable


def test_validation_errors_become_one_readable_line():
    with respx.mock(base_url=BASE) as mock:
        detail = [{"type": "string_too_long", "loc": ["body", "question"], "msg": "at most 2000 characters"}]
        mock.post("/v1/ask").respond(422, json={"detail": detail})
        with pytest.raises(ApiError) as e:
            RagClient(BASE).ask("q")
    assert e.value.message == "HTTP 422: body.question: at most 2000 characters"
