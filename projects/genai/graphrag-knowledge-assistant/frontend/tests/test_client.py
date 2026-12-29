# Author: Animesh Kumar Dubey

"""KnowledgeClient against a mocked API: paths, parameters, headers and error mapping."""

from __future__ import annotations

import json

import httpx
import pytest
import respx

from kg_ui.client import ApiError, KnowledgeClient, detail_message

from .conftest import BASE


def test_reads_send_the_right_paths_and_parameters(api, bodies):
    with KnowledgeClient(BASE) as c:
        assert c.ready()["generator"] == "extractive-stand-in"
        hits = c.entities("payments", None, 10)
        assert hits and all("payments" in " ".join([h["name"], *h["aliases"]]).lower() for h in hits)
        assert c.entity("e_f552a5953027")["name"] == "Payments"
        assert len(c.communities()) == len(bodies["communities"])
        assert c.community("L1-C0")["children"]
        assert c.evaluation()["overall"]["auto"]["fact_recall"] == 1.0
    search = next(call.request for call in api.calls if call.request.url.path == "/entities")
    assert search.url.params["q"] == "payments" and search.url.params["limit"] == "10"
    assert "type" not in search.url.params  # empty filters are not sent
    assert all("X-API-Key" not in call.request.headers for call in api.calls)


def test_ids_are_escaped_in_paths():
    with respx.mock(base_url=BASE) as mock:
        route = mock.get("/communities/L0%2FC0").respond(json={"id": "L0/C0"})
        with KnowledgeClient(BASE) as c:
            assert c.community("L0/C0")["id"] == "L0/C0"
        assert route.called


def test_ready_returns_the_body_when_the_store_is_down():
    with respx.mock(base_url=BASE) as mock:
        mock.get("/readyz").respond(503, json={"ready": False, "checks": {"store": False}, "store": "postgres"})
        with KnowledgeClient(BASE) as c:
            assert c.ready()["ready"] is False


def test_evaluation_is_none_without_a_report():
    with respx.mock(base_url=BASE) as mock:
        mock.get("/evaluation").respond(404, json={"detail": "no evaluation report"})
        with KnowledgeClient(BASE) as c:
            assert c.evaluation() is None


def test_query_adds_the_cache_header(api):
    with KnowledgeClient(BASE) as c:
        result = c.query("Who leads the team that owns the service affected by INC-2041?", "local")
    assert result["mode"] == "local" and result["cache"] == "miss"
    assert json.loads(api.calls.last.request.content) == {
        "question": "Who leads the team that owns the service affected by INC-2041?",
        "mode": "local",
    }


def test_writes_send_the_key(api):
    with KnowledgeClient(BASE, "session-key") as c:
        added = c.add_document("# Title\n\nBody.", "team-ops")
        run = c.reindex("full")
    assert added["http_status"] == 201 and added["status"] == "indexed"
    assert run["run"]["status"] == "succeeded"
    posts = [call.request for call in api.calls if call.request.method == "POST"]
    assert all(r.headers["X-API-Key"] == "session-key" for r in posts)
    assert json.loads(posts[0].content) == {"content": "# Title\n\nBody.", "source": "web-ui", "doc_id": "team-ops"}
    assert json.loads(posts[1].content) == {"mode": "full"}


@pytest.mark.parametrize(
    ("status", "body", "expected"),
    [
        (401, {"detail": "missing or invalid X-API-Key"}, "Set the API key in the sidebar"),
        (503, {"detail": "writes are disabled: set KG_API_KEYS"}, "HTTP 503: writes are disabled"),
        (429, {"detail": "rate limit exceeded"}, "Rate limit exceeded"),
        (422, None, "question: String should have at least 3 characters"),
    ],
)
def test_errors_carry_the_api_detail(bodies, status, body, expected):
    body = body or bodies["query_422"]["body"]
    with respx.mock(base_url=BASE) as mock:
        mock.post("/query").respond(status, json=body)
        with KnowledgeClient(BASE) as c, pytest.raises(ApiError) as err:
            c.query("hi")
    assert expected in err.value.message and err.value.status_code == status


def test_unreachable_api():
    with respx.mock(base_url=BASE) as mock:
        mock.get("/documents").mock(side_effect=httpx.ConnectError("refused"))
        with KnowledgeClient(BASE) as c, pytest.raises(ApiError) as err:
            c.documents()
    assert err.value.unreachable and "cannot reach the API" in err.value.message


def test_detail_message_shapes():
    assert detail_message("plain") == "plain"
    assert detail_message([{"loc": ["query", "limit"], "msg": "too small"}, {"msg": "bad"}]) == (
        "limit: too small; bad"
    )
    assert detail_message({"odd": True}) == "unexpected error"


@pytest.mark.parametrize(
    ("error", "timed_out"), [(httpx.ReadTimeout("slow"), True), (httpx.ConnectTimeout("gone"), False)]
)
def test_a_slow_api_is_not_an_unreachable_one(error, timed_out):
    with respx.mock(base_url=BASE) as mock:
        mock.post("/index").mock(side_effect=error)
        with KnowledgeClient(BASE) as c, pytest.raises(ApiError) as err:
            c.reindex()
    assert err.value.timed_out is timed_out and err.value.unreachable is not timed_out


def test_calls_that_wait_for_a_model_get_a_longer_timeout(api):
    with KnowledgeClient(BASE) as c:
        c.documents()
        c.query("Who leads Payments?")
        c.add_document("# T")
        c.reindex()
    waits = {
        call.request.url.path + call.request.method: call.request.extensions["timeout"]["read"] for call in api.calls
    }
    assert waits == {"/documentsGET": 30.0, "/queryPOST": 300.0, "/documentsPOST": 300.0, "/indexPOST": 300.0}
