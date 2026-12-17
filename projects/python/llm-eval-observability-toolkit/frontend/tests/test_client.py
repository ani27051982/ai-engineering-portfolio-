# ObsClient against a mocked API: paths, query parameters, error mapping and the offline case.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import httpx
import pytest
import respx

from obs_ui.client import ApiError, ObsClient

from .conftest import BASE


def test_summary_sends_window_and_group_by(api):
    with ObsClient(BASE) as c:
        body = c.summary("1d", "route")
    call = api.calls.last.request
    assert call.url.path == "/v1/metrics/summary"
    assert call.url.params["window"] == "1d" and call.url.params["group_by"] == "route"
    assert "end" not in call.url.params
    assert {g["key"] for g in body["groups"]} == {"extract.invoice", "rag.answer", "support.answer"}


def test_traces_drops_empty_filters(api):
    with ObsClient(BASE) as c:
        rows = c.traces(route="extract.invoice", status=None, limit=5)
    params = api.calls.last.request.url.params
    assert params["route"] == "extract.invoice" and params["limit"] == "5"
    assert "status" not in params and "min_latency_ms" not in params
    assert rows and all(r["route"] == "extract.invoice" for r in rows)


def test_trace_alerts_runs_and_compare(api, bodies):
    with ObsClient(BASE) as c:
        assert c.trace(bodies["trace_error"]["trace_id"])["status"] == "ERROR"
        assert c.alerts("resolved") == bodies["alerts"]["alerts"]
        assert c.alerts("firing") == []
        assert [r["run_id"] for r in c.runs()] == ["offline-lite-v2", "offline-lite", "offline-pro"]
        assert c.run("offline-lite")["run_id"] == "offline-lite"
        assert c.compare("offline-pro", "offline-lite")["passed"] is False
        assert c.compare("offline-pro", "offline-lite-v2")["passed"] is True


def test_ready_reports_the_status_code():
    with respx.mock(base_url=BASE) as mock:
        mock.get("/readyz").respond(503, json={"status": "not ready", "checks": {"store": False}})
        with ObsClient(BASE) as c:
            ready = c.ready()
    assert ready["http_status"] == 503 and ready["checks"] == {"store": False}


def test_http_errors_carry_the_detail():
    with respx.mock(base_url=BASE) as mock:
        mock.get("/v1/traces/abc").respond(404, json={"detail": "trace abc not found"})
        with ObsClient(BASE) as c, pytest.raises(ApiError) as err:
            c.trace("abc")
    assert err.value.not_found and not err.value.unreachable
    assert "trace abc not found" in err.value.message


def test_connection_errors_are_unreachable():
    with respx.mock(base_url=BASE) as mock:
        mock.get(path__regex=r".*").mock(side_effect=httpx.ConnectError("refused"))
        with ObsClient(BASE) as c, pytest.raises(ApiError) as err:
            c.runs()
        with ObsClient(BASE) as c, pytest.raises(ApiError):
            c.ready()
    assert err.value.unreachable and err.value.status_code is None
