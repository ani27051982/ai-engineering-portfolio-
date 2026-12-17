# Fixtures for the UI tests: response bodies captured from the real API, a respx mock of the API
# and a runner for one page with streamlit.testing AppTest.
#
# Author: Animesh Kumar Dubey

"""``fixtures/api_bodies.json`` was captured with ``python -m scripts.capture_ui_fixtures`` in the
project root, so the pages are tested against the shapes the API really returns."""

from __future__ import annotations

import copy
import json
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
import respx
from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[1]
BASE = "http://rag-api.test"
BODIES = json.loads((Path(__file__).parent / "fixtures" / "api_bodies.json").read_text(encoding="utf-8"))


@pytest.fixture
def bodies() -> dict:
    return copy.deepcopy(BODIES)


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("API_BASE_URL", BASE)
    monkeypatch.delenv("REGRAG_API_KEY", raising=False)


@pytest.fixture
def api(bodies: dict) -> Iterator[respx.MockRouter]:
    with respx.mock(base_url=BASE, assert_all_called=False) as mock:
        mock.get("/healthz").respond(json=bodies["health"])
        mock.get("/v1/documents").respond(json=bodies["documents"])
        mock.get(path__regex=r"^/v1/documents/.+/versions/.+/sections/.+$").respond(json=bodies["section"])
        mock.post("/v1/ask").respond(json=bodies["ask_answered"])
        mock.get("/v1/audit").respond(json=bodies["audit_recent"])
        mock.get("/v1/stats").respond(json=bodies["stats"])
        mock.post("/v1/eval/run").respond(json=bodies["eval_good"])

        def search(request):
            mode = json.loads(request.content)["mode"]
            return respx.MockResponse(200, json=bodies[f"search_{mode}"])

        mock.post("/v1/search").mock(side_effect=search)
        yield mock


@pytest.fixture
def page() -> Callable[..., AppTest]:
    def run(path: str, **session: object) -> AppTest:
        at = AppTest.from_file(str(ROOT / path), default_timeout=30)
        for key, value in session.items():
            at.session_state[key] = value
        return at.run()

    return run
