# Unit tests for the maintenance scripts: regen_goldens writes the same goldens and baseline that
# are committed (into a temporary folder here), and capture_ui_fixtures records the API bodies
# the Streamlit tests replay, with the same keys and shapes as the committed fixture file.
#
# Author: Animesh Kumar Dubey

import json
import runpy
import sys

import pytest

from scripts import capture_ui_fixtures, regen_goldens

from ..conftest import FIXTURES, ROOT


def test_regen_goldens_reproduces_the_committed_files(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(regen_goldens, "FIXTURES", tmp_path / "fixtures")
    monkeypatch.setattr(regen_goldens, "BASELINE", tmp_path / "baselines" / "baseline.json")
    monkeypatch.setattr(sys, "argv", ["regen_goldens", "--baseline"])
    regen_goldens.main()
    out = capsys.readouterr().out.splitlines()
    assert out == ["wrote tests/fixtures/eval_report_good.json", "wrote tests/fixtures/eval_report_degraded.json",
                   "wrote tests/fixtures/corpus_fingerprint.json", "wrote baselines/baseline.json"]
    for name in ("eval_report_good.json", "eval_report_degraded.json", "corpus_fingerprint.json"):
        assert (tmp_path / "fixtures" / name).read_text() == (FIXTURES / name).read_text()
    written = json.loads((tmp_path / "baselines" / "baseline.json").read_text())
    assert written == json.loads((ROOT / "baselines" / "baseline.json").read_text())


def test_regen_goldens_without_baseline_leaves_it_alone(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(regen_goldens, "FIXTURES", tmp_path)
    monkeypatch.setattr(regen_goldens, "BASELINE", tmp_path / "baseline.json")
    monkeypatch.setattr(regen_goldens, "build_all", lambda: {"one.json": {"a": 1}, "_baseline": {"b": 2}})
    monkeypatch.setattr(sys, "argv", ["regen_goldens"])
    regen_goldens.main()
    assert capsys.readouterr().out.strip() == "wrote tests/fixtures/one.json"
    assert json.loads((tmp_path / "one.json").read_text()) == {"a": 1}
    assert not (tmp_path / "baseline.json").exists()


def test_regen_goldens_entry_point_shows_help(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["regen_goldens", "--help"])
    with pytest.raises(SystemExit) as exc:
        runpy.run_module("scripts.regen_goldens", run_name="__main__")
    assert exc.value.code == 0 and "--baseline" in capsys.readouterr().out


def test_capture_ui_fixtures_records_the_api_bodies(monkeypatch, tmp_path, capsys):
    out = tmp_path / "frontend" / "tests" / "fixtures" / "api_bodies.json"
    monkeypatch.setattr(capture_ui_fixtures, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(capture_ui_fixtures, "OUT", out)
    capture_ui_fixtures.main()
    assert capsys.readouterr().out.strip() == "wrote frontend/tests/fixtures/api_bodies.json"
    bodies = json.loads(out.read_text())
    committed = json.loads((ROOT / "frontend" / "tests" / "fixtures" / "api_bodies.json").read_text())
    assert list(bodies) == list(committed)
    assert bodies["ask_answered"]["refused"] is False and bodies["ask_answered"]["citations"]
    assert bodies["ask_refused"]["refused"] is True
    assert bodies["ask_refused"]["refusal_reason"] == committed["ask_refused"]["refusal_reason"]
    assert [r["mode"] for r in (bodies["search_hybrid"], bodies["search_bm25"], bodies["search_dense"])] == \
        ["hybrid", "bm25", "dense"]
    assert bodies["section"] == committed["section"] and bodies["documents"] == committed["documents"]
    assert len(bodies["audit_recent"]) == len(committed["audit_recent"]) == 2
