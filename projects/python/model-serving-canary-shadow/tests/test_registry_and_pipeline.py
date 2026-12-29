# Author: Animesh Kumar Dubey

"""Local registry behaviour, MLflow fallback, the training script and the pipeline."""

import json
import sys

import pytest

from app.registry import LocalFileRegistry, ProductionChanged, RegistryError, build_registry


def test_local_registry_versions_and_history(tmp_path, models):
    reg = LocalFileRegistry(tmp_path, "m")
    assert reg.get_production() is None
    assert reg.register(models["baseline"], {"accuracy": 0.9}).version == "v1"
    assert reg.register(models["similar"]).version == "v2"
    assert [v.version for v in reg.list_versions()] == ["v1", "v2"]
    assert reg.get_version("v1").metrics == {"accuracy": 0.9}

    reg.set_production("v1")
    reg.set_production("v2")
    assert reg.get_production() == "v2"
    assert reg.production_history() == ["v1"]
    assert reg.rollback_production() == "v1"
    with pytest.raises(RegistryError):
        reg.rollback_production()
    with pytest.raises(RegistryError):
        reg.get_version("v9")
    with pytest.raises(RegistryError):
        reg.set_production("../etc")


def test_a_registration_that_stopped_half_way_does_not_block_the_next(tmp_path, models):
    reg = LocalFileRegistry(tmp_path, "m")
    (tmp_path / "m" / "versions" / "v1").mkdir(parents=True)  # no meta.json
    assert reg.register(models["baseline"]).version == "v2"
    assert [v.version for v in reg.list_versions()] == ["v2"]


def test_local_registry_refuses_a_change_decided_on_another_version(tmp_path, models):
    reg = LocalFileRegistry(tmp_path, "m")
    for name in ("baseline", "similar", "flipped"):
        reg.register(models[name])
    reg.set_production("v1", expected=None)
    reg.set_production("v2", expected="v1")
    with pytest.raises(ProductionChanged):
        reg.set_production("v3", expected="v1")
    with pytest.raises(ProductionChanged):
        reg.rollback_production(expected="v3")
    assert (reg.get_production(), reg.production_history()) == ("v2", ["v1"])


def test_loaded_model_predicts_like_original(tmp_path, models, data):
    _, X_test, _, _ = data
    reg = LocalFileRegistry(tmp_path, "m")
    reg.register(models["baseline"])
    loaded = reg.load("v1")
    assert (loaded.predict(X_test) == models["baseline"].predict(X_test)).all()


def test_build_registry_falls_back_without_mlflow(tmp_path, monkeypatch):
    monkeypatch.setitem(sys.modules, "mlflow", None)  # makes "import mlflow" fail
    reg = build_registry(tmp_path, "m", mlflow_tracking_uri="http://localhost:5000")
    assert isinstance(reg, LocalFileRegistry)
    assert isinstance(build_registry(tmp_path, "m"), LocalFileRegistry)


def test_train_script_registers_two_versions(tmp_path, capsys):
    from scripts.train import main

    assert main(["--registry-dir", str(tmp_path), "--model-name", "m"]) == 0
    reg = LocalFileRegistry(tmp_path, "m")
    versions = reg.list_versions()
    assert [v.version for v in versions] == ["v1", "v2"]
    assert reg.get_production() == "v1"
    for v in versions:
        assert v.metrics["accuracy"] > 0.9
        assert v.metrics["roc_auc"] > 0.9
    assert "production version: v1" in capsys.readouterr().out


def test_pipeline_trains_registers_and_starts_shadow(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from app.config import Settings
    from app.main import create_app
    from pipelines.run_pipeline import main

    monkeypatch.delenv("ADMIN_TOKEN", raising=False)
    state_file = tmp_path / "router_state.json"
    args = ["--registry-dir", str(tmp_path / "reg"), "--model-name", "m"]
    args += ["--serving-url", "http://127.0.0.1:9", "--state-file", str(state_file)]
    assert main(args) == 0

    reg = LocalFileRegistry(tmp_path / "reg", "m")
    assert reg.get_production() == "v1"  # baseline bootstrapped on an empty registry
    assert json.loads(state_file.read_text())["candidate_version"] == "v2"

    settings = Settings(
        registry_dir=tmp_path / "reg", model_name="m", router_state_file=state_file
    )
    health = TestClient(create_app(settings)).get("/health").json()
    assert (health["candidate_version"], health["mode"]) == ("v2", "shadow")


def test_airflow_dag_module_imports_without_airflow():
    import pipelines.retrain_dag as dag_module

    try:
        import airflow  # noqa: F401
    except ImportError:
        assert dag_module.dag is None
