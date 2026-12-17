# Pytest fixtures: offline environment, trained models, a seeded model registry
# and API test clients.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import os
from collections.abc import Callable

import pytest
from fastapi.testclient import TestClient
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from app.config import GateConfig, Settings
from app.main import create_app
from app.registry import LocalFileRegistry
from app.training import load_data
from tests.fakes import BrokenModel, FlippedModel

ADMIN_TOKEN = "test-admin-token"
MODEL_NAME = "test-model"

# Integration tests read these once, here. Every test then runs with them removed from
# the environment, so the offline tests behave the same whether or not they are set.
EXTERNAL_ENV = ("DATABASE_URL", "REDIS_URL", "KAFKA_BOOTSTRAP_SERVERS")
INTEGRATION_ENV = {name: os.environ.get(name) for name in EXTERNAL_ENV}


@pytest.fixture(autouse=True)
def _offline_environment(monkeypatch):
    for name in EXTERNAL_ENV:
        monkeypatch.delenv(name, raising=False)


def pytest_collection_modifyitems(config, items):
    needs = {"postgres": "DATABASE_URL", "redis": "REDIS_URL", "kafka": "KAFKA_BOOTSTRAP_SERVERS"}
    for item in items:
        for marker, env in needs.items():
            if marker in item.keywords and not INTEGRATION_ENV[env]:
                item.add_marker(pytest.mark.skip(reason=f"{env} is not set"))


@pytest.fixture(scope="session")
def data():
    return load_data()


@pytest.fixture(scope="session")
def models(data):
    X_train, _, y_train, _ = data

    def lr(**kwargs):
        return Pipeline(
            [("scale", StandardScaler()), ("clf", LogisticRegression(max_iter=5000, **kwargs))]
        ).fit(X_train, y_train)

    baseline = lr()
    similar = lr(class_weight="balanced")  # close to the baseline, not identical
    return {
        "baseline": baseline,
        "similar": similar,
        "flipped": FlippedModel(baseline),
        "broken": BrokenModel(X_train.shape[1]),
    }


@pytest.fixture
def rows(data) -> list[list[float]]:
    _, X_test, _, _ = data
    return [[float(v) for v in row] for row in X_test]


@pytest.fixture
def registry(tmp_path, models) -> LocalFileRegistry:
    """v1 baseline (production), v2 similar, v3 flipped, v4 broken."""
    reg = LocalFileRegistry(tmp_path / "registry", MODEL_NAME)
    reg.register(models["baseline"], {"accuracy": 0.98}, {"class_weight": None}, "baseline")
    reg.register(models["similar"], {"accuracy": 0.98}, {"class_weight": "balanced"}, "similar")
    reg.register(models["flipped"], {}, {}, "flipped")
    reg.register(models["broken"], {}, {}, "broken")
    reg.set_production("v1")
    return reg


@pytest.fixture
def make_client(tmp_path, registry) -> Callable[..., TestClient]:
    def _make(
        admin_token: str | None = ADMIN_TOKEN,
        gates: GateConfig | None = None,
        canary_mirror: bool = True,
    ) -> TestClient:
        settings = Settings(
            registry_dir=tmp_path / "registry",
            model_name=MODEL_NAME,
            admin_token=admin_token,
            router_state_file=tmp_path / "router_state.json",
            canary_mirror=canary_mirror,
            gates=gates or GateConfig(min_samples=20),
        )
        return TestClient(create_app(settings, registry))

    return _make


@pytest.fixture
def client(make_client) -> TestClient:
    return make_client()


@pytest.fixture
def admin_headers() -> dict[str, str]:
    return {"X-Admin-Token": ADMIN_TOKEN}
