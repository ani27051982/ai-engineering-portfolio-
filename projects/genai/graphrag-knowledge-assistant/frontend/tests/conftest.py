# Author: Animesh Kumar Dubey

"""Fixtures: response bodies in the API's real shapes, a mocked API (respx) and a page runner.

``fixtures/api_bodies.json`` was recorded from the project's own API (``uvicorn graphrag_kb.api:get_app``
with the offline stand-ins and the synthetic corpus indexed into an in-memory snapshot, after
``graphrag_kb eval`` wrote the evaluation report). The evaluation's per-question rows are cut to two
questions of each type to keep the file small; everything else is as the API returned it.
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
BASE = "http://knowledge-api.test"
BODIES = json.loads((Path(__file__).parent / "fixtures" / "api_bodies.json").read_text())
PAYMENTS = "e_f552a5953027"
DANA = "e_b7ad13071d01"


@pytest.fixture
def bodies() -> dict:
    return copy.deepcopy(BODIES)


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setenv("API_BASE_URL", BASE)
    st.cache_data.clear()
    yield
    st.cache_data.clear()


def _query(bodies: dict) -> Callable[[httpx.Request], httpx.Response]:
    def answer(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        if len(body["question"]) < 3:
            return httpx.Response(422, json=bodies["query_422"]["body"])
        if "wifi" in body["question"]:
            return httpx.Response(200, json=bodies["query_refused"], headers={"X-Cache": "miss"})
        result = {k: v for k, v in bodies["query"][body["mode"]].items() if k != "_x_cache"}
        return httpx.Response(200, json=result, headers={"X-Cache": "miss"})

    return answer


def _entities(bodies: dict) -> Callable[[httpx.Request], httpx.Response]:
    def search(request: httpx.Request) -> httpx.Response:
        q = request.url.params.get("q", "").lower()
        etype = request.url.params.get("type")
        limit = int(request.url.params.get("limit", "50"))
        hits = [
            e
            for e in bodies["entities"]
            if (not q or any(q in n.lower() for n in [e["name"], *e["aliases"]]))
            and (not etype or e["type"].lower() == etype.lower())
        ]
        return httpx.Response(200, json=hits[:limit])

    return search


@pytest.fixture
def api(bodies: dict) -> Iterator[respx.MockRouter]:
    """A mocked knowledge API answering every endpoint with the recorded bodies."""
    with respx.mock(base_url=BASE, assert_all_called=False) as mock:
        mock.get("/readyz").respond(json=bodies["readyz"])
        mock.get("/documents").respond(json=bodies["documents"])
        mock.get("/entities").mock(side_effect=_entities(bodies))
        mock.get(f"/entities/{PAYMENTS}").respond(json=bodies["entity_payments"])
        mock.get(f"/entities/{DANA}").respond(json=bodies["entity_dana"])
        mock.get(path__regex=r"^/entities/e_[0-9a-f]+$").respond(404, json={"detail": "unknown entity"})
        mock.get("/communities").respond(json=bodies["communities"])
        mock.get("/communities/L1-C0").respond(json=bodies["community_L1_C0"])
        mock.get("/communities/L0-C0").respond(json=bodies["community_L0_C0"])
        mock.get(path__regex=r"^/communities/.+$").respond(404, json={"detail": "unknown community"})
        mock.get("/evaluation").respond(json=bodies["evaluation"])
        mock.post("/query").mock(side_effect=_query(bodies))
        mock.post("/documents").respond(201, json=bodies["post_document"]["body"])
        mock.post("/index").respond(json=bodies["post_index"])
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
