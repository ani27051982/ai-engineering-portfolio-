# Author: Animesh Kumar Dubey

"""The MLflow registry adapter against an in-memory stand-in for the mlflow package, the
log consumer's /healthz and /metrics server, its command line (wired to fakes), and the
migration command's argument check."""

from __future__ import annotations

import json
import sys
import types
import urllib.error
import urllib.request
from types import SimpleNamespace

import pytest

from app import log_consumer
from app.config import Settings
from app.log_consumer import LogWriterStopped, PredictionLogConsumer, serve_metrics
from app.registry import MlflowRegistry, ProductionChanged, RegistryError, build_registry
from tests.kafka_fakes import FakeConsumer, FakeProducer


# ---- a small in-memory MLflow ---------------------------------------------------------

class FakeMlflowClient:
    def __init__(self, store):
        self.store = store

    def search_model_versions(self, query):
        if "run_id=" in query:
            run_id = query.split("run_id='")[1].rstrip("'")
            return [mv for mv in self.store["versions"] if mv.run_id == run_id]
        return list(self.store["versions"])

    def update_model_version(self, name, version, description):
        for mv in self.store["versions"]:
            if mv.version == version:
                mv.description = description

    def get_run(self, run_id):
        run = self.store["runs"][run_id]
        return SimpleNamespace(data=SimpleNamespace(metrics=run["metrics"], params=run["params"]))

    def get_model_version(self, name, number):
        for mv in self.store["versions"]:
            if mv.version == number:
                return mv
        raise LookupError(f"no version {number}")

    def get_model_version_by_alias(self, name, alias):
        number = self.store["aliases"].get(alias)
        if number is None:
            raise LookupError("no alias")
        return self.get_model_version(name, number)

    def get_registered_model(self, name):
        if self.store.get("broken_model"):
            raise RuntimeError("registry unavailable")
        return SimpleNamespace(tags=dict(self.store["tags"]))

    def set_registered_model_tag(self, name, key, value):
        self.store["tags"][key] = value

    def set_registered_model_alias(self, name, alias, number):
        self.store["aliases"][alias] = number


def fake_mlflow(store, old_signature=False):
    """A module object with the parts of mlflow the adapter calls."""
    module = types.ModuleType("mlflow")
    module.set_tracking_uri = lambda uri: store.setdefault("uri", uri)

    class Run:
        def __enter__(self):
            run_id = f"run-{len(store['runs']) + 1}"
            store["runs"][run_id] = {"metrics": {}, "params": {}}
            store["current"] = run_id
            return SimpleNamespace(info=SimpleNamespace(run_id=run_id))

        def __exit__(self, *exc):
            return False

    module.start_run = lambda run_name: Run()
    module.log_params = lambda params: store["runs"][store["current"]]["params"].update(params)
    module.log_metrics = lambda metrics: store["runs"][store["current"]]["metrics"].update(metrics)

    def log_model(model, registered_model_name, name=None, artifact_path=None):
        if old_signature and name is not None:
            raise TypeError("log_model() got an unexpected keyword argument 'name'")
        number = str(len(store["versions"]) + 1)
        store["versions"].append(SimpleNamespace(
            version=number, run_id=store["current"], creation_timestamp=1_765_000_000_000,
            description=""))
        store["models"][number] = model

    module.sklearn = SimpleNamespace(
        log_model=log_model,
        load_model=lambda uri: store["models"][uri.rsplit("/", 1)[1]])
    module.MlflowClient = lambda: FakeMlflowClient(store)
    return module


@pytest.fixture
def mlflow_store(monkeypatch):
    store = {"runs": {}, "versions": [], "models": {}, "aliases": {}, "tags": {}}
    monkeypatch.setitem(sys.modules, "mlflow", fake_mlflow(store))
    return store


def test_mlflow_registry_registers_lists_and_loads_versions(mlflow_store):
    registry = MlflowRegistry("http://mlflow:5000", "churn")
    assert mlflow_store["uri"] == "http://mlflow:5000"
    v1 = registry.register("model-a", metrics={"auc": 0.81}, params={"C": 1.0},
                           description="baseline")
    v2 = registry.register("model-b")
    assert (v1.version, v1.metrics, v1.params, v1.description) == (
        "v1", {"auc": 0.81}, {"C": 1.0}, "baseline")
    assert v2.version == "v2" and v2.metrics == {}

    listed = registry.list_versions()
    assert [m.version for m in listed] == ["v1", "v2"]
    assert listed[0].description == "baseline" and listed[0].metrics == {"auc": 0.81}
    assert listed[0].created_at.startswith("2025-12-06T")
    assert registry.get_version("v2").version == "v2"
    assert registry.load("v1") == "model-a"
    with pytest.raises(RegistryError):
        registry.get_version("v9")
    with pytest.raises(RegistryError):
        registry.get_version("latest")


def test_mlflow_registry_production_alias_history_and_rollback(mlflow_store):
    registry = MlflowRegistry("http://mlflow:5000", "churn")
    for model in ("a", "b", "c"):
        registry.register(model)
    assert registry.get_production() is None and registry.production_history() == []
    registry.set_production("v1")
    registry.set_production("v1")  # already production: no history entry
    registry.set_production("v2")
    registry.set_production("v3")
    assert registry.get_production() == "v3"
    assert registry.production_history() == ["v1", "v2"]
    assert registry.rollback_production() == "v2"
    assert registry.rollback_production() == "v1"
    assert registry.get_production() == "v1"
    with pytest.raises(RegistryError, match="no earlier production version"):
        registry.rollback_production()

    mlflow_store["broken_model"] = True
    assert registry.production_history() == []


def test_mlflow_registry_supports_the_mlflow_2_log_model_signature(monkeypatch):
    store = {"runs": {}, "versions": [], "models": {}, "aliases": {}, "tags": {}}
    monkeypatch.setitem(sys.modules, "mlflow", fake_mlflow(store, old_signature=True))
    registry = MlflowRegistry("http://mlflow:5000", "churn")
    assert registry.register("model").version == "v1"


def test_build_registry_prefers_mlflow_then_falls_back(mlflow_store, tmp_path, monkeypatch):
    chosen = build_registry(tmp_path, "churn", "http://mlflow:5000")
    assert isinstance(chosen, MlflowRegistry)

    monkeypatch.setitem(sys.modules, "mlflow", None)  # "not installed": import raises
    fallback = build_registry(tmp_path, "churn", "http://mlflow:5000")
    assert type(fallback).__name__ == "LocalFileRegistry"
    with pytest.raises(RegistryError, match="needs DATABASE_URL"):
        build_registry(tmp_path, "churn", backend="postgres")


def test_a_forced_mlflow_registry_is_never_replaced_by_another(mlflow_store, tmp_path,
                                                              monkeypatch):
    assert isinstance(build_registry(tmp_path, "churn", "http://mlflow:5000", backend="mlflow"),
                      MlflowRegistry)
    with pytest.raises(RegistryError, match="MLFLOW_TRACKING_URI"):
        build_registry(tmp_path, "churn", backend="mlflow")
    monkeypatch.setitem(sys.modules, "mlflow", None)
    with pytest.raises(RegistryError, match="not installed"):
        build_registry(tmp_path, "churn", "http://mlflow:5000", backend="mlflow")


def test_mlflow_registry_refuses_a_change_decided_on_another_version(mlflow_store):
    registry = MlflowRegistry("http://mlflow:5000", "churn")
    for model in ("a", "b"):
        registry.register(model)
    registry.set_production("v1", expected=None)
    with pytest.raises(ProductionChanged):
        registry.set_production("v2", expected=None)
    registry.set_production("v2", expected="v1")
    with pytest.raises(ProductionChanged):
        registry.rollback_production(expected="v1")
    assert registry.rollback_production(expected="v2") == "v1"


# ---- the log consumer's probe server and command line ----------------------------------

def _get(url):
    try:
        with urllib.request.urlopen(url, timeout=5) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode()


def make_worker():
    settings = Settings(kafka_bootstrap_servers="fake:9092")
    return PredictionLogConsumer(settings, FakeConsumer([]), FakeProducer(), pg_log=None)


def test_metrics_server_reports_health_metrics_and_404():
    worker = make_worker()
    worker.stats.lag = {"model-serving.predictions[0]": 4}
    server = serve_metrics(worker, 0, stale_after_s=60)
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        assert _get(base + "/healthz") == (200, "ok\n")
        status, body = _get(base + "/metrics")
        assert status == 200 and "log_consumer_consumed_total 0" in body
        assert 'log_consumer_lag{partition="model-serving.predictions[0]"} 4' in body
        assert _get(base + "/nope")[0] == 404
        worker.last_poll -= 120
        assert _get(base + "/healthz") == (503, "stalled\n")
    finally:
        server.shutdown()
        server.server_close()


def test_consumer_lag_and_rebalance_logging(caplog):
    worker = make_worker()
    tp = SimpleNamespace(topic="model-serving.predictions", partition=1, offset=-1)
    worker.consumer = SimpleNamespace(
        assignment=lambda: [tp], position=lambda parts: parts,
        get_watermark_offsets=lambda tp, timeout, cached: (3, 10))
    assert worker.consumer_lag() == {"model-serving.predictions[1]": 7}
    worker.consumer = SimpleNamespace(assignment=lambda: (_ for _ in ()).throw(RuntimeError("x")))
    assert worker.consumer_lag() == {}
    with caplog.at_level("INFO"):
        worker._on_assign(None, [tp])
        worker._on_revoke(None, [tp])
    assert "assigned model-serving.predictions[1]" in caplog.text
    assert "revoked model-serving.predictions[1]" in caplog.text


def test_log_consumer_main_needs_database_and_kafka(monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
    with pytest.raises(SystemExit) as exc:
        log_consumer.main([])
    assert exc.value.code == 2


@pytest.fixture
def wired(monkeypatch):
    """main() with the pool, migrations, Kafka clients and topics replaced by fakes."""
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@db:5432/x")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "fake:9092")
    monkeypatch.setenv("DB_MIGRATE_ON_START", "true")
    calls = {"migrate": 0, "topics": 0, "closed": False, "signals": []}

    class Pool:
        def close(self):
            calls["closed"] = True

    import app.db as db
    import app.events.kafka as kafka
    import app.pg_log as pg_log

    monkeypatch.setattr(db, "make_pool", lambda *a, **k: Pool())
    monkeypatch.setattr(db, "migrate", lambda pool: calls.__setitem__("migrate", calls["migrate"] + 1))
    monkeypatch.setattr(kafka, "make_consumer", lambda settings: FakeConsumer([]))
    monkeypatch.setattr(kafka, "make_producer", lambda settings, role: FakeProducer())
    monkeypatch.setattr(kafka, "ensure_topics",
                        lambda settings: calls.__setitem__("topics", calls["topics"] + 1) or [])
    monkeypatch.setattr(pg_log, "PostgresPredictionLog", lambda pool: SimpleNamespace())
    monkeypatch.setattr(log_consumer.signal, "signal",
                        lambda sig, handler: calls["signals"].append((sig, handler)))
    return calls


def test_log_consumer_main_runs_until_idle_and_prints_stats(wired, capsys):
    assert log_consumer.main(["--idle-timeout", "0", "--metrics-port", "0",
                              "--create-topics"]) == 0
    out = capsys.readouterr().out.strip().splitlines()
    assert out[0] == "created topics: none (all exist)"
    assert json.loads(out[-1])["consumed"] == 0
    assert wired["migrate"] == 1 and wired["topics"] == 1 and wired["closed"]
    assert len(wired["signals"]) == 2
    handler = wired["signals"][0][1]
    handler(15, None)  # a signal only asks the loop to stop


def test_log_consumer_main_exits_2_when_the_writer_stops(wired, monkeypatch):
    def stopped(self, *args, **kwargs):
        raise LogWriterStopped("postgres unavailable")

    monkeypatch.setattr(PredictionLogConsumer, "run", stopped)
    monkeypatch.setattr(log_consumer, "serve_metrics",
                        lambda worker, port: SimpleNamespace(shutdown=lambda: None,
                                                             server_close=lambda: None))
    assert log_consumer.main(["--metrics-port", "9999"]) == 2
    assert wired["closed"]


def test_migrate_command_needs_a_database_url(monkeypatch, capsys):
    from app import migrate

    monkeypatch.delenv("DATABASE_URL", raising=False)
    with pytest.raises(SystemExit) as exc:
        migrate.main([])
    assert exc.value.code == 2
    assert "set DATABASE_URL" in capsys.readouterr().err
