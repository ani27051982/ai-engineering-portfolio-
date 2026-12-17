# Author: Animesh Kumar Dubey

"""Fixtures: response bodies in the API's real shapes, a mocked API (respx) and a page runner.

``fixtures/api_bodies.json`` was recorded from the project's own API (``sqlagent.api.create_app``
with the offline stand-in generator on the full synthetic DuckDB warehouse, after
``python -m sqlagent eval`` wrote the evaluation report). The evaluation's per-question rows and the
schema's verified examples are cut to a few to keep the file small; everything else is as returned.
"""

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
BASE = "http://analytics-api.test"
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


def _ask(bodies: dict) -> Callable[[httpx.Request], httpx.Response]:
    def answer(request: httpx.Request) -> httpx.Response:
        question = json.loads(request.content)["question"]
        if len(question) < 3:
            return httpx.Response(422, json=bodies["ask_422"]["body"])
        if "salary" in question:
            body = bodies["ask_refused"]
        elif "Monthly" in question:
            body = bodies["ask_line"]
        elif "total" in question:
            body = bodies["ask_number"]
        elif request.headers.get("X-Tenant") == "West":
            body = bodies["ask_west"]
        else:
            body = bodies["ask_bar"]
        return httpx.Response(200, json=body, headers={"X-RateLimit-Remaining": "59"})

    return answer


@pytest.fixture
def api(bodies: dict) -> Iterator[respx.MockRouter]:
    """A mocked analytics API answering every endpoint with the recorded bodies."""
    with respx.mock(base_url=BASE, assert_all_called=False) as mock:
        mock.get("/readyz").respond(json=bodies["readyz"])
        mock.get("/schema").respond(json=bodies["schema"])
        mock.get("/history").respond(json=bodies["history"])
        mock.get("/evaluation").respond(json=bodies["evaluation"])
        mock.post("/ask").mock(side_effect=_ask(bodies))
        mock.post("/feedback").respond(201, json=bodies["feedback"]["body"])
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
