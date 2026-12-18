# Author: Animesh Kumar Dubey

"""The retraining pipeline's Airflow task callables and admin API path, the training
script's options, and the traffic script against the gateway app."""

from __future__ import annotations

import json
import runpy
import sys

import httpx
import pytest
from fastapi.testclient import TestClient



class TaskInstance:
    def __init__(self, values):
        self.values = values

    def xcom_pull(self, task_ids):
        return self.values[task_ids]


def test_dag_callables_pass_xcom_results_between_the_steps(tmp_path, monkeypatch):
    import pipelines.retrain_dag as dag
    import pipelines.steps as steps

    calls = []
    monkeypatch.setattr(dag, "WORK_DIR", str(tmp_path / "work"))
    monkeypatch.setattr(dag, "REGISTRY_DIR", str(tmp_path / "reg"))
    monkeypatch.setenv("ADMIN_TOKEN", "t0ken")
    monkeypatch.setattr(steps, "train_step", lambda work_dir: calls.append(("train", work_dir)) or "T")
    monkeypatch.setattr(steps, "register_step",
                        lambda trained, reg, name, uri: calls.append(("register", trained, reg)) or "R")
    monkeypatch.setattr(steps, "start_shadow_step",
                        lambda registered, url, token, state: calls.append(
                            ("shadow", registered, token, state)) or "S")

    assert dag._train(run_id="run-7") == "T"
    assert dag._register(ti=TaskInstance({"train": "T"})) == "R"
    assert dag._start_shadow(ti=TaskInstance({"register": "R"})) == "S"
    assert calls == [
        ("train", str(tmp_path / "work" / "run-7")),
        ("register", "T", str(tmp_path / "reg")),
        ("shadow", "R", "t0ken", str(tmp_path / "reg" / "router_state.json")),
    ]


def test_start_shadow_uses_the_admin_api_when_the_gateway_answers(tmp_path, monkeypatch):
    from pipelines.steps import start_shadow_step

    seen = {}

    def post(url, json, headers, timeout):
        seen.update(url=url, json=json, headers=headers)
        return httpx.Response(200, json={"mode": "shadow"}, request=httpx.Request("POST", url))

    monkeypatch.setattr(httpx, "post", post)
    result = start_shadow_step({"candidate_version": "v3"}, "http://gw:8000/", "secret",
                               str(tmp_path / "state.json"))
    assert result == {"applied_via": "admin_api", "router": {"mode": "shadow"}}
    assert seen == {"url": "http://gw:8000/admin/router",
                    "json": {"candidate_version": "v3", "mode": "shadow"},
                    "headers": {"X-Admin-Token": "secret"}}
    assert not (tmp_path / "state.json").exists()


def test_start_shadow_falls_back_to_the_state_file_on_an_http_error(tmp_path, monkeypatch):
    from pipelines.steps import start_shadow_step

    def post(url, json, headers, timeout):
        return httpx.Response(401, request=httpx.Request("POST", url))

    monkeypatch.setattr(httpx, "post", post)
    state = tmp_path / "deep" / "state.json"
    result = start_shadow_step({"candidate_version": "v3"}, "http://gw:8000", "wrong", str(state))
    assert result["applied_via"] == "state_file"
    assert json.loads(state.read_text()) == {"candidate_version": "v3", "mode": "shadow",
                                             "canary_percent": 0.0}


def test_train_script_if_empty_and_example_file(tmp_path, monkeypatch, capsys):
    import scripts.train as train

    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setattr(train, "EXAMPLES_DIR", tmp_path / "examples")
    reg = str(tmp_path / "reg")
    assert train.main(["--registry-dir", reg, "--model-name", "m", "--write-example"]) == 0
    example = json.loads((tmp_path / "examples" / "predict_request.json").read_text())
    assert len(example["features"]) == 30
    capsys.readouterr()
    assert train.main(["--registry-dir", reg, "--model-name", "m", "--if-empty"]) == 0
    out = capsys.readouterr().out
    assert "registry already has 2 versions; nothing to do" in out
    assert "production version: v1" in out


def test_send_traffic_round_robins_over_gateways(tmp_path, monkeypatch, capsys):
    import scripts.send_traffic as send_traffic
    from app.config import Settings
    from app.main import create_app
    from scripts.train import main as train

    monkeypatch.delenv("DATABASE_URL", raising=False)
    assert train(["--registry-dir", str(tmp_path), "--model-name", "m"]) == 0
    settings = Settings(registry_dir=tmp_path, model_name="m",
                        router_state_file=tmp_path / "router_state.json")
    app = create_app(settings)
    opened = []

    def client(base_url, timeout):
        opened.append(base_url)
        return TestClient(app, base_url=base_url)

    monkeypatch.setattr(send_traffic.httpx, "Client", client)
    capsys.readouterr()
    assert send_traffic.main(["--n", "6", "--base-url", "http://a", "--base-url", "http://b"]) == 0
    out = capsys.readouterr().out.splitlines()
    assert opened == ["http://a", "http://b"]
    assert out[0] == "sent 6 requests over 2 gateways"
    assert out[1] == "routes: {'production': 6}" and out[2] == "served by: {'v1': 6}"


def test_script_entry_points_show_their_usage(monkeypatch, capsys):
    for module in ("scripts.send_traffic", "scripts.train", "pipelines.run_pipeline", "app.migrate",
                   "app.log_consumer"):
        monkeypatch.setattr(sys, "argv", [module, "--help"])
        with pytest.raises(SystemExit) as exc:
            runpy.run_module(module, run_name="__main__")
        assert exc.value.code == 0
        assert "usage:" in capsys.readouterr().out

