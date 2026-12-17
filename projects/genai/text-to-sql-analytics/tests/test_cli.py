# Tests for the CLI: loading the warehouse, asking a question and service-only
# commands.
#
# Author: Animesh Kumar Dubey

import json

from sqlagent.cli import main


def test_load_warehouse_and_ask(tmp_path, monkeypatch, capsys):
    path = tmp_path / "small.duckdb"
    assert main(["load-warehouse", "--scale", "0.05", "--path", str(path)]) == 0
    assert "data version" in capsys.readouterr().out
    monkeypatch.setenv("WAREHOUSE_PATH", str(path))
    assert main(["ask", "How", "many", "stores", "are", "there?"]) == 0
    out = capsys.readouterr().out
    assert "status: answered" in out and "(stand-in)" in out
    assert main(["ask", "--json", "--tenant", "West", "Net revenue by store region in 2025"]) == 0
    body = json.loads(capsys.readouterr().out)
    assert [r[0] for r in body["rows"]] == ["West"]


def test_commands_that_need_services_explain_themselves(capsys):
    assert main(["migrate"]) == 2
    assert "DATABASE_URL" in capsys.readouterr().err
    assert main(["load-warehouse", "--backend", "postgres"]) == 2
