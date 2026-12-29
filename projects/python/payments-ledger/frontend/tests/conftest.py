# Fixtures for the UI tests: response bodies captured from the real API (api_bodies.json),
# a mocked ledger API (respx) and a page runner built on streamlit.testing AppTest.
#
# Author: Animesh Kumar Dubey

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
BASE = "http://ledger.test"
BODIES = json.loads((Path(__file__).with_name("api_bodies.json")).read_text(encoding="utf-8"))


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
    """A mocked ledger API answering every read with the captured bodies."""
    with respx.mock(base_url=BASE, assert_all_called=False) as mock:
        mock.get("/v1/me").respond(json=bodies["me"])
        mock.get("/readyz").respond(json=bodies["ready"])
        mock.get("/v1/payments").respond(json=bodies["payments"])
        for p in bodies["payments"]["items"]:
            detail = (
                bodies["payment"]
                if p["id"] == bodies["payment"]["id"]
                else {**p, "history": [], "refunds": [], "ledger_transaction_ids": [], "allowed_actions": []}
            )
            mock.get(f"/v1/payments/{p['id']}").respond(json=detail)
        for tx_id, tx in bodies["transactions"].items():
            mock.get(f"/v1/ledger/transactions/{tx_id}").respond(json=tx)
        mock.get("/v1/ledger/trial-balance").respond(json=bodies["trial_balance"])
        mock.get(url__regex=r".*/v1/accounts/[^/]+/balance$").respond(json=bodies["balance"])
        mock.get(url__regex=r".*/v1/accounts/[^/]+/postings.*").respond(json=bodies["postings"])
        mock.get(f"/v1/reconciliations/{bodies['report']['id']}").respond(json=bodies["report"])
        mock.post("/v1/reconciliations").respond(201, json=bodies["report"])
        yield mock


@pytest.fixture
def page() -> Callable[..., AppTest]:
    def run(path: str) -> AppTest:
        return AppTest.from_file(str(ROOT / path), default_timeout=30).run()

    return run
