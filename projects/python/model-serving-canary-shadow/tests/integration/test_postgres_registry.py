# Author: Animesh Kumar Dubey

"""PostgresRegistry and the migration runner against a real PostgreSQL."""

from __future__ import annotations

import threading

import pytest

from app.db import applied_versions, discover, migrate
from app.pg_registry import PostgresRegistry
from app.registry import ProductionChanged, RegistryError, build_registry

pytestmark = pytest.mark.postgres


def test_migrations_apply_once(pg_pool):
    assert applied_versions(pg_pool) == [m.version for m in discover()]
    assert migrate(pg_pool) == []  # second run: nothing to do
    with pg_pool.connection() as conn:
        tables = {r[0] for r in conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema()"
        )}
    assert {"schema_migrations", "registered_models", "model_versions",
            "model_release_audit", "prediction_log"} <= tables


def test_versions_metrics_and_artifacts_in_postgres(pg_pool, models, data):
    _, X_test, _, _ = data
    reg = PostgresRegistry(pg_pool, "m", actor="tests")
    assert reg.get_production() is None and reg.list_versions() == []
    v1 = reg.register(models["baseline"], {"accuracy": 0.9, "roc_auc": 0.99}, {"C": 1.0}, "base")
    v2 = reg.register(models["similar"])
    assert (v1.version, v2.version) == ("v1", "v2")
    assert [v.version for v in reg.list_versions()] == ["v1", "v2"]
    assert reg.get_version("v1").metrics == {"accuracy": 0.9, "roc_auc": 0.99}
    assert reg.get_version("v1").params == {"C": 1.0}
    loaded = reg.load("v1")
    assert (loaded.predict(X_test) == models["baseline"].predict(X_test)).all()
    with pg_pool.connection() as conn:
        row = conn.execute(
            "SELECT artifact IS NOT NULL, artifact_uri, metrics->>'roc_auc' "
            "FROM model_versions WHERE model_name = 'm' AND version_number = 1"
        ).fetchone()
    assert row == (True, None, "0.99")  # bytea in the row, metrics queryable as JSONB
    for bad in ("v9", "../etc", ""):
        with pytest.raises(RegistryError):
            reg.get_version(bad)


def test_production_pointer_history_and_audit(pg_pool, models):
    reg = PostgresRegistry(pg_pool, "m", actor="replica-a")
    for _ in range(3):
        reg.register(models["baseline"])
    reg.set_production("v1")
    reg.set_production("v2", details={"paired_samples": 120})
    reg.set_production("v2")  # no-op
    reg.set_production("v3")
    assert reg.get_production() == "v3"
    assert reg.production_history() == ["v1", "v2"]
    assert reg.rollback_production() == "v2"
    assert reg.rollback_production() == "v1"
    with pytest.raises(RegistryError):
        reg.rollback_production()
    with pytest.raises(RegistryError):
        reg.set_production("v7")

    audit = reg.audit_log()
    assert [(a["action"], a["from_version"], a["to_version"]) for a in audit[:5]] == [
        ("rollback", "v2", "v1"),
        ("rollback", "v3", "v2"),
        ("promote", "v2", "v3"),
        ("promote", "v1", "v2"),
        ("promote", None, "v1"),
    ]
    assert audit[3]["details"] == {"paired_samples": 120}
    assert audit[3]["actor"] == "replica-a"
    assert sum(a["action"] == "register" for a in audit) == 3


def test_a_change_decided_on_another_production_version_is_refused(pg_pool, models):
    reg = PostgresRegistry(pg_pool, "m")
    for name in ("baseline", "similar", "flipped"):
        reg.register(models[name])
    reg.set_production("v1", expected=None)
    reg.set_production("v2", expected="v1")
    with pytest.raises(ProductionChanged):
        reg.set_production("v3", expected="v1")
    with pytest.raises(ProductionChanged):
        reg.rollback_production(expected="v3")
    assert (reg.get_production(), reg.production_history()) == ("v2", ["v1"])
    assert reg.rollback_production(expected="v2") == "v1"


def test_artifact_files_are_checked_against_their_hash(pg_pool, models, tmp_path):
    reg = PostgresRegistry(pg_pool, "m", artifact_dir=tmp_path / "artifacts")
    reg.register(models["baseline"])
    with pg_pool.connection() as conn:
        uri, in_row = conn.execute(
            "SELECT artifact_uri, artifact IS NOT NULL FROM model_versions"
        ).fetchone()
    assert in_row is False and uri.endswith("m/v1/model.joblib")
    assert reg.load("v1") is not None
    with open(uri, "ab") as fh:
        fh.write(b"tampered")
    with pytest.raises(RegistryError, match="SHA-256"):
        reg.load("v1")


def test_concurrent_registrations_get_distinct_versions(pg_pool, models):
    reg = PostgresRegistry(pg_pool, "m")
    versions: list[str] = []
    lock = threading.Lock()

    def register() -> None:
        mv = reg.register(models["baseline"])
        with lock:
            versions.append(mv.version)

    threads = [threading.Thread(target=register) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(versions, key=lambda v: int(v[1:])) == ["v1", "v2", "v3", "v4"]


def test_build_registry_picks_postgres_for_a_pool(pg_pool, tmp_path):
    assert isinstance(build_registry(tmp_path, "m", pool=pg_pool), PostgresRegistry)
    assert not isinstance(build_registry(tmp_path, "m", pool=pg_pool, backend="local"),
                          PostgresRegistry)


def test_train_script_seeds_postgres_once(pg_url, tmp_path, capsys):
    from scripts.train import main

    args = ["--registry-dir", str(tmp_path), "--model-name", "m", "--database-url", pg_url]
    assert main(args + ["--if-empty"]) == 0
    assert main(args + ["--if-empty"]) == 0
    out = capsys.readouterr().out
    assert "registered v2" in out and "registry already has 2 versions" in out


def test_migrate_command_applies_then_reports_up_to_date(pg_url, capsys):
    from app import migrate as migrate_cmd

    assert migrate_cmd.main(["--database-url", pg_url]) == 0
    first = capsys.readouterr().out.splitlines()
    assert first[0].startswith("applied: 001") and first[1].startswith("schema version: ")
    assert migrate_cmd.main(["--database-url", pg_url]) == 0
    again = capsys.readouterr().out.splitlines()
    assert again[0] == "applied: nothing (up to date)" and again[1] == first[1]


def test_pipeline_register_step_migrates_and_uses_postgres(pg_url, tmp_path):
    from pipelines.steps import register_step, train_step

    trained = train_step(str(tmp_path / "work"))
    first = register_step(trained, str(tmp_path / "unused"), "m", database_url=pg_url)
    assert first["bootstrapped_baseline"] == "v1" and first["candidate_version"] == "v2"
    second = register_step(trained, str(tmp_path / "unused"), "m", database_url=pg_url)
    assert second["bootstrapped_baseline"] is None and second["candidate_version"] == "v3"
    assert second["production_version"] == "v1"
    assert not (tmp_path / "unused").exists()  # nothing written to the file registry
