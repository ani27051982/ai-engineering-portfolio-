# Tests for the UI's AnalyticsClient: identity headers, reads, feedback and
# error mapping.
#
# Author: Animesh Kumar Dubey

import httpx
import pytest
import respx

from sql_ui.client import AnalyticsClient, ApiError, detail_message, identity_headers

from .conftest import BASE


def test_identity_headers_are_sent(api):
    with AnalyticsClient(BASE, "secret", "alice", "West") as c:
        c.ask("Net revenue by store region in 2025")
    sent = api.calls.last.request.headers
    assert sent["X-API-Key"] == "secret" and sent["X-User-Id"] == "alice" and sent["X-Tenant"] == "West"
    assert identity_headers(None, None, None) == {}


def test_reads(api, bodies):
    with AnalyticsClient(BASE) as c:
        assert c.ready()["generator"] == "stand-in-rules"
        assert c.schema()["warehouse"]["row_counts"]["calendar"] == 731
        assert len(c.history()) == len(bodies["history"]["items"])
        assert c.evaluation()["summary"]["questions"] == 80
    assert api.calls[2].request.url.params["limit"] == "50"


def test_ask_adds_the_rate_limit_header(api):
    with AnalyticsClient(BASE) as c:
        body = c.ask("Net revenue by store region in 2025")
    assert body["status"] == "answered" and body["rate_limit_remaining"] == 59


def test_feedback_payload_and_status(api):
    with AnalyticsClient(BASE, user_id="analyst") as c:
        out = c.feedback("a" * 32, "down", corrected_sql="  SELECT 1  ", comment="")
    assert out["http_status"] == 201
    import json

    assert json.loads(api.calls.last.request.content) == {
        "query_id": "a" * 32,
        "rating": "down",
        "corrected_sql": "SELECT 1",
    }


def test_evaluation_404_is_none(api):
    api.get("/evaluation").respond(404, json={"detail": "no evaluation has been run yet"})
    with AnalyticsClient(BASE) as c:
        assert c.evaluation() is None


def test_ready_503_is_a_state(api):
    api.get("/readyz").respond(503, json={"ready": False, "checks": {"warehouse": False}})
    with AnalyticsClient(BASE) as c:
        assert c.ready()["ready"] is False


@pytest.mark.parametrize(
    "status,body,headers,expected",
    [
        (401, {"detail": "missing or invalid X-API-Key"}, {}, "Set the API key in the sidebar"),
        (429, {"detail": "rate limit exceeded"}, {"Retry-After": "12"}, "try again in 12 s"),
        (422, {"detail": [{"loc": ["body", "question"], "msg": "too short"}]}, {}, "HTTP 422: question: too short"),
        (500, "boom", {}, "HTTP 500"),
    ],
)
def test_errors_become_api_errors(status, body, headers, expected):
    with respx.mock(base_url=BASE) as mock:
        if isinstance(body, dict):
            mock.post("/ask").respond(status, json=body, headers=headers)
        else:
            mock.post("/ask").respond(status, text=body)
        with AnalyticsClient(BASE) as c, pytest.raises(ApiError) as err:
            c.ask("question")
    assert expected in err.value.message and err.value.status_code == status


def test_unreachable_and_timeout():
    with respx.mock(base_url=BASE) as mock:
        mock.get("/readyz").mock(side_effect=httpx.ConnectError("refused"))
        mock.get("/schema").mock(side_effect=httpx.ReadTimeout("slow"))
        with AnalyticsClient(BASE) as c:
            with pytest.raises(ApiError) as err:
                c.ready()
            assert err.value.unreachable
            with pytest.raises(ApiError, match="did not answer in time"):
                c.schema()


def test_detail_message_shapes():
    assert detail_message("plain") == "plain"
    assert detail_message([{"loc": ["header", "x-user-id"], "msg": "bad"}]) == "x-user-id: bad"
    assert detail_message(None) == "unexpected error"
