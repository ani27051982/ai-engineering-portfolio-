# Author: Animesh Kumar Dubey

"""Fixtures: response bodies in the gateway's real shapes, a mocked gateway (respx) and a page runner.

The bodies mirror what ``app/main.py`` returns (``/health``, ``/admin/router``,
``/admin/compare``, ``/admin/models``); the values are made up for the tests.
"""

from __future__ import annotations

import copy
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
import respx
import streamlit as st
from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[1]
BASE = "http://gateway.test"
TOKEN = "test-token"

HEALTH = {
    "status": "ok",
    "production_version": "v1",
    "candidate_version": "v2",
    "mode": "canary",
    "canary_percent": 20.0,
}
ROUTER = {k: v for k, v in HEALTH.items() if k != "status"}

GATES_PASS = {
    "passed": True,
    "checks": [
        {"gate": "candidate_configured", "passed": True, "value": "v2", "threshold": "set"},
        {"gate": "min_samples", "passed": True, "value": 300, "threshold": 100},
        {"gate": "min_agreement", "passed": True, "value": 0.98, "threshold": 0.9},
        {"gate": "max_error_rate", "passed": True, "value": 0.0, "threshold": 0.01},
        {"gate": "max_mean_probability_delta", "passed": True, "value": 0.0392, "threshold": 0.15},
        {"gate": "max_offline_auc_drop", "passed": True, "value": -0.0028, "threshold": 0.01},
    ],
}

COMPARE = {
    "production_version": "v1",
    "candidate_version": "v2",
    "logged_records": 600,
    "paired_samples": 300,
    "agreement_rate": 0.98,
    "mean_probability_delta": 0.0392,
    "versions": {
        "v1": {
            "requests": 300,
            "served": 247,
            "mirrored": 53,
            "errors": 0,
            "error_rate": 0.0,
            "latency_ms": {"p50": 7.2, "p95": 8.3},
        },
        "v2": {
            "requests": 300,
            "served": 53,
            "mirrored": 247,
            "errors": 0,
            "error_rate": 0.0,
            "latency_ms": {"p50": 0.33, "p95": 0.4},
        },
    },
    "mode": "canary",
    "canary_percent": 20.0,
    "window_id": "383fdc9416fa441b",
    "log_backend": "postgres",
    "offline_metrics": {"production": {"roc_auc": 0.9949}, "candidate": {"roc_auc": 0.9977}},
    "promotion_gates": GATES_PASS,
}

MODELS = {
    "production_version": "v1",
    "production_history": [],
    "versions": [
        {
            "version": "v1",
            "created_at": "2026-12-16T09:58:13+00:00",
            "description": "Random forest baseline",
            "metrics": {"accuracy": 0.958, "f1": 0.967, "roc_auc": 0.9949, "test_rows": 143},
            "params": {"algorithm": "random_forest"},
        },
        {
            "version": "v2",
            "created_at": "2026-12-16T09:58:14+00:00",
            "description": "Scaled logistic regression challenger",
            "metrics": {"accuracy": 0.986, "f1": 0.9889, "roc_auc": 0.9977, "test_rows": 143},
            "params": {"algorithm": "logistic_regression"},
        },
    ],
    "release_audit": [
        {
            "action": "promote",
            "from_version": None,
            "to_version": "v1",
            "actor": "scripts.train",
            "details": {},
            "at": "2026-12-16T09:58:15+00:00",
        },
    ],
}


@pytest.fixture
def bodies() -> dict:
    return copy.deepcopy({"health": HEALTH, "router": ROUTER, "compare": COMPARE, "models": MODELS})


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setenv("API_BASE_URL", BASE)
    st.cache_data.clear()
    yield
    st.cache_data.clear()


@pytest.fixture
def gateway(bodies: dict) -> Iterator[respx.MockRouter]:
    """A mocked gateway answering every read endpoint with ``bodies``."""
    with respx.mock(base_url=BASE, assert_all_called=False) as mock:
        mock.get("/health").respond(json=bodies["health"])
        mock.get("/admin/router").respond(json=bodies["router"])
        mock.get("/admin/compare").respond(json=bodies["compare"])
        mock.get("/admin/models").respond(json=bodies["models"])
        yield mock


@pytest.fixture
def page() -> Callable[..., AppTest]:
    """Run a page script, optionally with the admin token already entered."""

    def run(path: str, token: str | None = TOKEN) -> AppTest:
        at = AppTest.from_file(str(ROOT / path), default_timeout=30)
        if token:
            at.session_state["admin_token"] = token
        return at.run()

    return run
