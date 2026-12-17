# Author: Animesh Kumar Dubey

"""Configuration, migrations discovery, the Redis store when Redis is down, manifests."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from fastapi.testclient import TestClient

from app.config import Settings
from app.db import MIGRATIONS_DIR, MigrationError, discover
from app.main import create_app
from app.router_store import RedisRouterStore, RouterStoreUnavailable
from app.routing import Mode, RouterState
from tests.conftest import ADMIN_TOKEN, MODEL_NAME

ROOT = Path(__file__).resolve().parent.parent


def test_settings_from_env(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@db:5432/model_serving")
    monkeypatch.setenv("REDIS_URL", "redis://cache:6379/3")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    monkeypatch.setenv("REPLICA_ID", "gw-1")
    s = Settings.from_env()
    assert (s.database_url, s.redis_url, s.kafka_bootstrap_servers) == (
        "postgresql://u:p@db:5432/model_serving", "redis://cache:6379/3", "kafka:9092")
    assert (s.resolved_prediction_log, s.prediction_transport) == ("postgres", "kafka")
    assert (s.redis_key_prefix, s.replica_id) == ("msg:", "gw-1")
    monkeypatch.setenv("KAFKA_ENABLED", "false")
    assert Settings.from_env().prediction_transport == "direct"


def test_default_settings_stay_offline():
    s = Settings()
    assert (s.resolved_prediction_log, s.prediction_transport, s.kafka_on) == (
        "memory", "memory", False)
    with pytest.raises(ValueError):
        Settings(prediction_log="postgres").validate()
    with pytest.raises(ValueError):
        Settings(registry_backend="s3").validate()


def test_migrations_are_numbered_without_gaps(tmp_path):
    assert [m.version for m in discover()] == [1, 2]
    assert all(m.path.parent == MIGRATIONS_DIR for m in discover())
    (tmp_path / "001_a.sql").write_text("SELECT 1")
    (tmp_path / "003_c.sql").write_text("SELECT 1")
    with pytest.raises(MigrationError):
        discover(tmp_path)


def _down_store(registry, **kwargs) -> RedisRouterStore:
    # Nothing listens on port 1: every call fails fast with "connection refused".
    return RedisRouterStore.from_url("redis://127.0.0.1:1/3", registry, MODEL_NAME,
                                     listen=False, **kwargs)


def test_redis_down_routes_production_only_and_refuses_writes(registry):
    store = _down_store(registry)
    state = store.get()
    assert (state.production_version, state.candidate_version, state.mode) == ("v1", None, Mode.OFF)
    with pytest.raises(RouterStoreUnavailable):
        store.put(RouterState(production_version="v1"))
    with pytest.raises(RouterStoreUnavailable):
        with store.release_lock():
            pass
    assert store.stats()["errors"] >= 1


def test_redis_down_keeps_the_last_known_state(registry):
    store = _down_store(registry, cache_ttl_s=0)
    known = RouterState(production_version="v1", candidate_version="v2", mode=Mode.SHADOW,
                        window_id="w")
    store._cached = known  # as if read before Redis went away
    store._dirty = False
    assert store.get().candidate_version == "v2"
    assert store.stats()["stale_reads"] == 1


def test_gateway_with_redis_down_serves_and_returns_503_on_admin(tmp_path, registry, rows):
    settings = Settings(registry_dir=tmp_path, model_name=MODEL_NAME, admin_token=ADMIN_TOKEN,
                        redis_url="redis://127.0.0.1:1/3")
    client = TestClient(create_app(settings, registry))
    try:
        assert client.post("/predict", json={"features": rows[0]}).json()["model_version"] == "v1"
        resp = client.post("/admin/router", json={"candidate_version": "v2", "mode": "shadow"},
                           headers={"X-Admin-Token": ADMIN_TOKEN})
        assert resp.status_code == 503
        assert client.get("/livez").json() == {"status": "alive"}
    finally:
        client.app.state.service.close()


def _yaml_files():
    return sorted((ROOT / "k8s").rglob("*.yaml")) + [ROOT / "docker-compose.yml"]


@pytest.mark.parametrize("path", _yaml_files(), ids=lambda p: str(p.relative_to(ROOT)))
def test_manifests_parse(path):
    docs = [d for d in yaml.safe_load_all(path.read_text()) if d is not None]
    assert docs


def test_kustomizations_reference_existing_files():
    for kustomization in (ROOT / "k8s").rglob("kustomization.yaml"):
        spec = yaml.safe_load(kustomization.read_text())
        for entry in spec.get("resources", []) + [p["path"] for p in spec.get("patches", [])
                                                  if "path" in p]:
            assert (kustomization.parent / entry).exists(), f"{kustomization}: {entry}"


def test_deployments_use_the_config_and_secret_the_base_defines():
    base = ROOT / "k8s" / "base"
    spec = yaml.safe_load((base / "kustomization.yaml").read_text())
    configmaps = {g["name"] for g in spec.get("configMapGenerator", [])}
    secrets = {g["name"] for g in spec.get("secretGenerator", [])}
    deployments = [d for f in base.glob("*.yaml") for d in yaml.safe_load_all(f.read_text())
                   if d and d.get("kind") == "Deployment"]
    assert {d["metadata"]["name"] for d in deployments} == {"model-gateway", "log-consumer", "release-ui"}
    for d in deployments:
        pod = d["spec"]["template"]["spec"]
        assert pod["securityContext"]["runAsNonRoot"] is True
        for c in pod["containers"]:
            refs = c.get("envFrom", [])
            assert {r["configMapRef"]["name"] for r in refs if "configMapRef" in r} <= configmaps
            assert {r["secretRef"]["name"] for r in refs if "secretRef" in r} <= secrets
            assert c["securityContext"]["readOnlyRootFilesystem"] is True
            assert c["resources"]["limits"] and c["readinessProbe"] and c["livenessProbe"]
