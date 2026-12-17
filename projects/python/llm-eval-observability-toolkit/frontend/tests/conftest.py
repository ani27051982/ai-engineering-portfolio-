# Fixtures: response bodies in the API's real shapes, a mocked API (respx) and a page runner.
#
# fixtures/api_bodies.json was captured from the llmobs API with the synthetic demo day and the three
# offline runs preloaded (tests/fixtures/capture_bodies.py), so every page is tested against what the
# API actually returns.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import copy
import json
from collections.abc import Callable, Iterator
from pathlib import Path

import httpx
import pytest
import respx
import streamlit as st
from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[1]
BASE = "http://llmobs-api.test"
BODIES = json.loads((Path(__file__).parent / "fixtures" / "api_bodies.json").read_text())
ERROR_TRACE = BODIES["trace_error"]["trace_id"]


@pytest.fixture
def bodies() -> dict:
    return copy.deepcopy(BODIES)


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setenv("API_BASE_URL", BASE)
    st.cache_data.clear()
    yield
    st.cache_data.clear()


def mock_api(mock: respx.MockRouter, bodies: dict) -> None:
    """Answer every endpoint the dashboard calls with the captured bodies."""

    def summary(request: httpx.Request) -> httpx.Response:
        group_by = request.url.params.get("group_by", "model")
        return httpx.Response(200, json=bodies["summary_1d_route" if group_by == "route" else "summary_1h_model"])

    def traces(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("status") == "ERROR":
            return httpx.Response(200, json=bodies["traces_error"])
        rows = bodies["traces"]["traces"]
        route = request.url.params.get("route")
        return httpx.Response(200, json={"traces": [t for t in rows if not route or t["route"] == route]})

    def trace(request: httpx.Request) -> httpx.Response:
        error = request.url.path.endswith(ERROR_TRACE)
        return httpx.Response(200, json=bodies["trace_error" if error else "trace_support"])

    def alerts(request: httpx.Request) -> httpx.Response:
        state = request.url.params.get("state")
        rows = bodies["alerts"]["alerts"]
        return httpx.Response(200, json={"alerts": [a for a in rows if not state or a["state"] == state]})

    def compare(request: httpx.Request) -> httpx.Response:
        bad = request.url.params.get("candidate") == "offline-lite"
        return httpx.Response(200, json=bodies["compare_bad" if bad else "compare_good"])

    mock.get("/readyz").respond(json=bodies["readyz"])
    mock.get("/v1/metrics/summary").mock(side_effect=summary)
    mock.get("/v1/traces").mock(side_effect=traces)
    mock.get(path__regex=r"^/v1/traces/[0-9a-f]+$").mock(side_effect=trace)
    mock.get("/v1/alerts").mock(side_effect=alerts)
    mock.get("/v1/offline/runs").respond(json=bodies["runs"])
    mock.get(path__regex=r"^/v1/offline/runs/.+$").respond(json=bodies["run_lite"])
    mock.get("/v1/offline/compare").mock(side_effect=compare)


@pytest.fixture
def api(bodies: dict) -> Iterator[respx.MockRouter]:
    with respx.mock(base_url=BASE, assert_all_called=False) as mock:
        mock_api(mock, bodies)
        yield mock


@pytest.fixture
def page() -> Callable[..., AppTest]:
    """Run one page script on its own (AppTest), optionally with session state set first."""

    def run(path: str, **session: object) -> AppTest:
        at = AppTest.from_file(str(ROOT / path), default_timeout=30)
        for key, value in session.items():
            at.session_state[key] = value
        return at.run()

    return run
