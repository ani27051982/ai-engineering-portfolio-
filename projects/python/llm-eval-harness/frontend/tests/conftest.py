# Author: Animesh Kumar Dubey

"""Fixtures: response bodies in the API's real shapes, a mocked API (respx) and a page runner.

``fixtures/api_bodies.json`` was captured from ``python -m evalh serve`` reading the report files of
``make eval`` (run ``demo``) and ``make eval-regressed`` (run ``regressed``), so every page is tested
against what the API actually returns. The data is the harness's synthetic demo suite.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
import respx
import streamlit as st
from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[1]
BASE = "http://eval-api.test"
BODIES = json.loads((Path(__file__).parent / "fixtures" / "api_bodies.json").read_text())


@pytest.fixture
def bodies() -> dict:
    return copy.deepcopy(BODIES)


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setenv("API_BASE_URL", BASE)
    st.cache_data.clear()
    yield
    st.cache_data.clear()


@pytest.fixture
def api(bodies: dict) -> Iterator[respx.MockRouter]:
    """A mocked eval API answering every endpoint with the captured bodies."""
    with respx.mock(base_url=BASE, assert_all_called=False) as mock:
        mock.get("/health").respond(json=bodies["health"])
        mock.get("/suites").respond(json=bodies["suites"])
        mock.get("/suites/support-agent").respond(json=bodies["suite"])
        mock.get("/runs").respond(json=bodies["runs"])
        mock.get("/runs/demo").respond(json=bodies["run_demo"])
        mock.get("/runs/regressed").respond(json=bodies["run_regressed"])
        mock.get(path__regex=r"^/runs/[^/]+/cases/.+$").respond(json=bodies["case"])
        mock.get("/trends").respond(json=bodies["trend"])
        mock.get("/trends/cases", params={"target": "demo-regressed"}).respond(json=bodies["case_trend"])
        mock.get("/trends/cases").respond(json=bodies["case_trend_all"])
        mock.get("/diff").respond(json=bodies["diff"])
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
