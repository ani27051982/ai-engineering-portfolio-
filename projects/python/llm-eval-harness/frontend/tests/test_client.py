# Author: Animesh Kumar Dubey

"""EvalClient against a mocked API: paths, query parameters, the token header and error mapping."""

from __future__ import annotations

import httpx
import pytest
import respx

from eval_ui.client import TOKEN_HEADER, ApiError, EvalClient

from .conftest import BASE


@pytest.fixture
def mock() -> respx.MockRouter:
    with respx.mock(base_url=BASE, assert_all_called=False) as m:
        yield m


def test_reads_send_only_the_parameters_given(mock, bodies):
    route = mock.get("/runs").respond(json=bodies["runs"])
    with EvalClient(BASE) as c:
        assert c.runs(suite="support-agent") == bodies["runs"]
    params = route.calls.last.request.url.params
    assert params["suite"] == "support-agent" and params["limit"] == "200" and "target" not in params
    assert TOKEN_HEADER not in route.calls.last.request.headers


def test_token_is_sent_when_given(mock, bodies):
    route = mock.get("/suites").respond(json=bodies["suites"])
    with EvalClient(BASE, "tok-123") as c:
        c.suites()
    assert route.calls.last.request.headers[TOKEN_HEADER] == "tok-123"


def test_ids_are_quoted_into_one_path_segment(mock, bodies):
    route = mock.get(path__regex=r"^/runs/.+").respond(json=bodies["case"])
    with EvalClient(BASE) as c:
        c.case("nightly.run 1", "a/b")
    assert route.calls.last.request.url.raw_path == b"/runs/nightly.run%201/cases/a%2Fb"


def test_diff_and_trends_parameters(mock, bodies):
    diff = mock.get("/diff").respond(json=bodies["diff"])
    trend = mock.get("/trends/cases").respond(json=bodies["case_trend"])
    with EvalClient(BASE) as c:
        c.diff("demo", "regressed", 0.1, 0.5)
        c.case_trend("support-agent", "demo", 5)
    assert dict(diff.calls.last.request.url.params) == {
        "base": "demo",
        "head": "regressed",
        "max_pass_rate_drop": "0.1",
        "max_judge_drop": "0.5",
    }
    assert dict(trend.calls.last.request.url.params) == {
        "suite": "support-agent",
        "target": "demo",
        "last": "5",
    }


def test_health_503_is_a_state(mock):
    mock.get("/health").respond(503, json={"status": "unavailable", "source": "postgres", "detail": "down"})
    with EvalClient(BASE) as c:
        assert c.health()["status"] == "unavailable"


@pytest.mark.parametrize(
    ("status", "detail", "expected"),
    [
        (401, "missing or wrong X-API-Token", "rejected the token"),
        (404, "no completed run 'x'", "no completed run 'x' (404)"),
        (503, "run history unavailable: no db", "cannot read its run history"),
    ],
)
def test_errors_carry_status_and_message(mock, status, detail, expected):
    mock.get("/runs/x").respond(status, json={"detail": detail})
    with EvalClient(BASE) as c, pytest.raises(ApiError) as err:
        c.run("x")
    assert err.value.status_code == status and expected in err.value.message
    assert err.value.not_found == (status == 404) and not err.value.unreachable


def test_non_json_error_body(mock):
    mock.get("/suites").respond(502, text="bad gateway")
    with EvalClient(BASE) as c, pytest.raises(ApiError, match="bad gateway"):
        c.suites()


def test_unreachable_and_timeout(mock):
    mock.get("/runs").mock(side_effect=httpx.ConnectError("refused"))
    mock.get("/suites").mock(side_effect=httpx.ReadTimeout("slow"))
    with EvalClient(BASE) as c:
        with pytest.raises(ApiError) as err:
            c.runs()
        assert err.value.unreachable and "cannot reach" in err.value.message
        with pytest.raises(ApiError, match="did not answer in time"):
            c.suites()
