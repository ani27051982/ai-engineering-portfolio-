# Tests for the training command line and the remaining export checks: the
# script writes the model and metrics where it is told and prints the metrics,
# and the validator refuses files the service could not load.
#
# Author: Animesh Kumar Dubey

import json
import runpy
import sys
from pathlib import Path

import pytest

TRAINING_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(TRAINING_DIR))

from fraud_training.export import validate_export  # noqa: E402
import train  # noqa: E402


def run_cli(monkeypatch, capsys, tmp_path, *, as_script=False):
    model = tmp_path / "out" / "model.json"
    metrics = tmp_path / "out" / "metrics.json"
    argv = ["train.py", "--rows", "3000", "--seed", "3", "--model-version", "cli-1",
            "--model-out", str(model), "--metrics-out", str(metrics)]
    monkeypatch.setattr(sys, "argv", argv)
    if as_script:
        runpy.run_path(str(TRAINING_DIR / "train.py"), run_name="__main__")
    else:
        train.main()
    return model, metrics, capsys.readouterr().out


def test_main_writes_the_model_and_metrics_it_prints(monkeypatch, capsys, tmp_path):
    model, metrics, out = run_cli(monkeypatch, capsys, tmp_path)
    export = json.loads(model.read_text())
    validate_export(export)
    assert export["model_version"] == "cli-1"
    written = json.loads(metrics.read_text())
    assert written["dataset"]["rows"] == 3000
    assert written["dataset"]["seed"] == 3
    printed, _, last_line = out.strip().rpartition("\n")
    assert json.loads(printed) == written
    assert last_line == f"model written to {model}"


def test_script_entry_point_runs_main(monkeypatch, capsys, tmp_path):
    model, _, out = run_cli(monkeypatch, capsys, tmp_path, as_script=True)
    assert model.exists()
    assert out.strip().endswith(f"model written to {model}")


def test_default_paths_point_at_the_project(monkeypatch):
    seen = {}

    def fake_run(rows, seed, model_out, metrics_out, model_version):
        seen.update(rows=rows, seed=seed, model_out=model_out, metrics_out=metrics_out, version=model_version)
        return {}

    monkeypatch.setattr(train, "run", fake_run)
    monkeypatch.setattr(sys, "argv", ["train.py"])
    train.main()
    project = TRAINING_DIR.parent
    assert seen == {
        "rows": 60_000,
        "seed": 42,
        "model_out": project / "model" / "fraud_model.json",
        "metrics_out": project / "training" / "metrics.json",
        "version": "fraud-lr-1.0.0",
    }


@pytest.fixture()
def valid_export():
    return json.loads((TRAINING_DIR.parent / "model" / "fraud_model.json").read_text())


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda e: {"feature_names": [], "means": [], "stds": [], "coefficients": []}, "no features"),
        (lambda e: {"stds": [0.0] + e["stds"][1:]}, "stds must be positive"),
        (lambda e: {"model_type": "gradient_boosting"}, "only logistic_regression"),
    ],
)
def test_validate_export_names_the_problem(valid_export, change, message):
    with pytest.raises(ValueError, match=message):
        validate_export(dict(valid_export, **change(valid_export)))


def test_pick_threshold_maximises_f1():
    import numpy as np

    y = np.array([0, 0, 0, 1, 1])
    scores = np.array([0.1, 0.2, 0.7, 0.8, 0.9])
    assert train.pick_threshold(y, scores) == pytest.approx(0.8)
    assert train.evaluate(y, scores, 0.8) == {"precision": 1.0, "recall": 1.0, "roc_auc": 1.0, "pr_auc": 1.0}
