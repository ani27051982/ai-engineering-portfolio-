# Unit tests for settings validation (no secret in any message or repr), the migration file
# discovery, and the command line interface on the offline path.
#
# Author: Animesh Kumar Dubey

import json

import pytest

from regrag import cli
from regrag.config import ConfigError, load_settings
from regrag.migrate import MigrationError, check_schema_name, discover

from ..conftest import FIXTURES


@pytest.fixture
def clean_env(monkeypatch):
    for name in ("DATABASE_URL", "REDIS_URL", "KAFKA_BOOTSTRAP_SERVERS", "OPENAI_API_KEY", "ANTHROPIC_API_KEY",
                 "LLM_PROVIDER", "EMBEDDINGS_PROVIDER", "SEARCH_BACKEND", "REGRAG_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


def test_defaults_are_offline(clean_env):
    s = load_settings()
    assert not s.database_url and not s.kafka.enabled and s.generator == "auto" and s.embedder == "hashing"
    assert s.kafka.answers_topic == "regrag-py.answers.v1"


def test_api_keys_switch_the_generator_only_and_stay_out_of_repr(clean_env):
    clean_env.setenv("ANTHROPIC_API_KEY", "sk-ant-secret")
    clean_env.setenv("OPENAI_API_KEY", "sk-openai-secret")
    s = load_settings()
    # the embeddings stay local: another provider would re-embed the stored corpus
    assert s.generator == "anthropic" and s.embedder == "hashing" and s.embedding_dim == 384
    assert "secret" not in repr(s)


@pytest.mark.parametrize("env, message", [
    ({"ASK_MODE": "fuzzy"}, "ASK_MODE"),
    ({"MIN_SUPPORT": "2"}, "MIN_SUPPORT"),
    ({"RRF_K": "sixty"}, "RRF_K"),
    ({"REDIS_URL": "http://x"}, "REDIS_URL"),
    ({"SEARCH_BACKEND": "postgres"}, "DATABASE_URL"),
    ({"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "PLAIN"}, "KAFKA_SASL_USERNAME"),
    ({"KAFKA_SECURITY_PROTOCOL": "TLS"}, "KAFKA_SECURITY_PROTOCOL"),
])
def test_invalid_settings_name_the_variable(clean_env, env, message):
    for k, v in env.items():
        clean_env.setenv(k, v)
    with pytest.raises(ConfigError, match=message):
        load_settings()


def test_migrations_are_numbered():
    ms = discover()
    assert [m.version for m in ms] == [1, 2, 3] and all(len(m.checksum) == 64 for m in ms)
    assert all(m.sql.splitlines()[0].startswith("--") for m in ms)
    with pytest.raises(MigrationError):
        check_schema_name("Bad-Name")


def test_cli_ask_search_documents(clean_env, capsys):
    assert cli.main(["ask", "How often are high risk customers reviewed?"]) == 0
    out = capsys.readouterr().out
    assert "every 12 months" in out and "[kyc-cdd-policy \u00a73.2]" in out
    assert cli.main(["ask", "What is a good recipe for banana bread?", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["refusal_reason"] == "OUT_OF_SCOPE"
    assert cli.main(["search", "chargeback", "--k", "2", "--mode", "bm25"]) == 0
    assert "bm25 #1" in capsys.readouterr().out
    assert cli.main(["documents", "--as-of", "2024-01-01"]) == 0
    listing = capsys.readouterr().out
    # on 2024-01-01 v1.0 of the retention policy is in force and v2.0 (2025-01-15) is not yet
    assert "in force    data-retention-policy          v1.0" in listing
    assert "not yet     data-retention-policy          v2.0" in listing
    assert cli.main(["documents", "--as-of", "2025-06-01"]) == 0
    assert "superseded  data-retention-policy          v1.0" in capsys.readouterr().out
    assert cli.main(["ask", "x", "--as-of", "yesterday"]) == 1


def test_cli_eval_gate_exit_codes(clean_env, capsys, tmp_path):
    good = FIXTURES / "eval_report_good.json"
    degraded = FIXTURES / "eval_report_degraded.json"
    baseline = FIXTURES.parent.parent / "baselines" / "baseline.json"
    assert cli.main(["eval", "gate", "--baseline", str(baseline), "--report", str(good)]) == 0
    assert cli.main(["eval", "gate", "--baseline", str(baseline), "--report", str(degraded),
                     "--out", str(tmp_path / "gate.json")]) == 1
    assert "FAILED" in capsys.readouterr().out
    assert json.loads((tmp_path / "gate.json").read_text())["passed"] is False
    other = json.loads(good.read_text(encoding="utf-8"))
    other["config"]["corpus_version"] = "0" * 16
    (tmp_path / "other.json").write_text(json.dumps(other), encoding="utf-8")
    assert cli.main(["eval", "gate", "--baseline", str(baseline), "--report", str(tmp_path / "other.json")]) == 2
    assert "NOT COMPARABLE" in capsys.readouterr().out


def test_cli_service_commands_need_their_variables(clean_env, capsys):
    assert cli.main(["migrate"]) == 2 and cli.main(["topics"]) == 2 and cli.main(["relay", "--once"]) == 2
    assert "DATABASE_URL is not set" in capsys.readouterr().err


def test_migration_discovery_rejects_bad_files(tmp_path):
    (tmp_path / "001_one.sql").write_text("-- one\n", encoding="utf-8")
    (tmp_path / "001_again.sql").write_text("-- again\n", encoding="utf-8")
    with pytest.raises(MigrationError, match="share a version number"):
        discover(tmp_path)
    (tmp_path / "second.sql").write_text("-- no number\n", encoding="utf-8")
    with pytest.raises(MigrationError, match="not NNN_name.sql: second.sql"):
        discover(tmp_path)
