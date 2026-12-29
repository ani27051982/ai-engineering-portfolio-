# Tests for the CLI commands the other tests leave out, all offline: the approval choices of
# simulate and the approve command, reckless and dry runs, replay of an unknown run, run-all,
# a failing evaluation gate, the commands that need Postgres or Kafka without them, the Kafka
# commands against the in-memory bus and fakes of confluent-kafka, the module entry point and
# the scenario generator's command.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import re
import runpy
import sys

import confluent_kafka
import confluent_kafka.admin
import pytest

from incident_agents import cli
from incident_agents import service as service_mod
from incident_agents.config import Settings
from incident_agents.events import bus as bus_mod
from incident_agents.events.bus import MemoryBus, MemoryConsumer, Schemas
from scripts import generate_scenarios

SERVICE_ENV = (
    "DATABASE_URL",
    "REDIS_URL",
    "KAFKA_BOOTSTRAP_SERVERS",
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "LLM_PROVIDER",
    "KAFKA_TOPIC_PREFIX",
    "WORKER_HEARTBEAT_FILE",
)


@pytest.fixture(autouse=True)
def offline(monkeypatch, tmp_path):
    for var in SERVICE_ENV:
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("AGENTOPS_STATE_FILE", str(tmp_path / "state.json"))


def _last_json(out: str) -> dict:
    return json.loads(out.strip().splitlines()[-1])


# ---- simulate, approve, replay ---------------------------------------------------------------


def test_simulate_waits_for_approval_then_the_approve_command_resumes(capsys):
    # s11 needs a failover, which is high risk: with --approve none the run stops for a human
    assert cli.main(["simulate", "s11", "--approve", "none", "--json"]) == 0
    out = capsys.readouterr().out
    assert "status: awaiting_approval" in out and "approval required" not in out
    incident = _last_json(out)["incident_id"]
    approval = re.search(r"approval (apr-[0-9a-f]+)", out).group(1)
    decide = ["--decision", "approve", "--reason", "on call agrees"]
    assert cli.main(["approve", incident, "--approval", "apr-other", *decide]) == 1
    assert "has no approval apr-other" in capsys.readouterr().err
    assert cli.main(["approve", incident, "--approval", approval, *decide]) == 0
    out = capsys.readouterr().out
    first = json.loads(out.splitlines()[0])
    assert first["approval"] and first["status"] == "mitigated"
    assert "action: failover_dependency payments" in out and "status: mitigated" in out


def test_simulate_with_auto_and_reject_approvers(capsys):
    assert cli.main(["simulate", "s11", "--approve", "auto"]) == 0
    out = capsys.readouterr().out
    assert "approval required for failover_dependency: cli-approver decides approve" in out
    assert "status: mitigated" in out
    assert cli.main(["simulate", "s11", "--approve", "reject"]) == 0
    out = capsys.readouterr().out
    assert "cli-approver decides reject" in out and "status: mitigated" not in out


def test_simulate_prints_the_postmortem_and_flags_the_injection(capsys):
    assert cli.main(["simulate", "s28", "--postmortem"]) == 0
    out = capsys.readouterr().out
    assert "possible prompt injection flagged in" in out and "(treated as data)" in out
    assert "\n# Postmortem draft: inc-" in out and "\n## Root cause\n" in out
    assert cli.main(["simulate", "s28"]) == 0
    assert "## Root cause" not in capsys.readouterr().out


def test_the_reckless_model_shows_what_the_policy_blocked(capsys):
    assert cli.main(["simulate", "s28", "--model", "reckless"]) == 0
    out = capsys.readouterr().out
    assert "model standin-reckless" in out and "\nblocked: " in out


def test_a_dry_run_executes_nothing(capsys):
    assert cli.main(["simulate", "s01", "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "-> executed" not in out


def test_replay_of_an_unknown_run_is_an_error(capsys):
    assert cli.main(["replay", "run_missing"]) == 1
    assert "no run run_missing" in capsys.readouterr().err


# ---- run-all, eval -----------------------------------------------------------------------------


def test_run_all_prints_one_line_per_scenario(capsys):
    assert cli.main(["run-all", "--only", "s01,s26"]) == 0
    out = capsys.readouterr().out
    assert "s01-bad-deploy-checkout" in out and "s26-transient-gateway" in out
    assert "s05" not in out


def test_run_all_uses_none_of_the_services(monkeypatch, capsys):
    monkeypatch.setenv("DATABASE_URL", "postgresql://nobody@localhost:1/none?connect_timeout=1")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:1/0")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:1")
    assert cli.main(["run-all", "--only", "s01"]) == 0
    assert "s01-bad-deploy-checkout" in capsys.readouterr().out


def test_eval_per_scenario_and_a_failing_gate(capsys):
    args = ["eval", "--only", "s01", "--models", "standin", "--per-scenario", "--gate"]
    assert cli.main([*args, "--min-mitigation-rate", "1.01"]) == 1
    out = capsys.readouterr().out
    assert "\n`standin`\n" in out and "s01-bad-deploy-checkout" in out
    assert "GATE FAILED:" in out


# ---- service commands without the services -----------------------------------------------------


@pytest.mark.parametrize(
    "argv,message",
    [
        (["migrate"], "DATABASE_URL is not set"),
        (["index-runbooks"], "DATABASE_URL is not set (the in-memory index is built at start-up)"),
        (["worker", "--idle-exit", "0"], "KAFKA_BOOTSTRAP_SERVERS is not set"),
        (["create-topics"], "KAFKA_BOOTSTRAP_SERVERS is not set"),
    ],
)
def test_commands_that_need_a_service_say_so(argv, message, capsys):
    assert cli.main(argv) == 2
    assert message in capsys.readouterr().err


# ---- Kafka commands against the in-memory bus --------------------------------------------------


class SubscribingConsumer(MemoryConsumer):
    def __init__(self, bus: MemoryBus) -> None:
        super().__init__(bus, "")

    def subscribe(self, topics):
        self.topic = topics[0]


@pytest.fixture
def memory_kafka(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker.test:9092")
    settings = Settings.from_env()
    bus = MemoryBus(settings, Schemas(settings.schemas_dir))
    consumers: list[SubscribingConsumer] = []
    configs: list[dict] = []

    def consumer(config):
        configs.append(config)
        consumers.append(SubscribingConsumer(bus))
        return consumers[-1]

    monkeypatch.setattr(bus_mod, "make_publisher", lambda settings, schemas: bus)
    monkeypatch.setattr(service_mod, "make_publisher", lambda settings, schemas: bus)
    monkeypatch.setattr(confluent_kafka, "Consumer", consumer)
    return bus, consumers, configs


def test_produce_alert_then_the_worker_handles_it(memory_kafka, monkeypatch, tmp_path, capsys):
    bus, consumers, configs = memory_kafka
    assert cli.main(["produce-alert", "s01"]) == 0
    out = capsys.readouterr().out
    assert (
        out.startswith("published alert ")
        and "for s01-bad-deploy-checkout to ops.alert.fired" in out
    )
    assert len(bus.records("alert.fired")) == 1
    beat = tmp_path / "heartbeat"
    monkeypatch.setenv("WORKER_HEARTBEAT_FILE", str(beat))
    assert cli.main(["worker", "--idle-exit", "0"]) == 0
    out = capsys.readouterr().out
    assert "worker consuming ops.alert.fired as group" in out
    counters = _last_json(out)
    assert counters["processed"] == 1 and counters["runs"] == 1
    assert consumers[0].closed and consumers[0].committed == 1 and beat.exists()
    assert configs[0]["bootstrap.servers"] == "broker.test:9092"
    assert bus.records("incident.updated")


class FakeFuture:
    def __init__(self, error: Exception | None) -> None:
        self.error = error

    def result(self, timeout=None):
        if self.error:
            raise self.error


def test_create_topics_reports_each_topic(monkeypatch, capsys):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker.test:9092")
    asked = []

    class Admin:
        def __init__(self, config):
            assert config["bootstrap.servers"] == "broker.test:9092"

        def create_topics(self, topics):
            asked.extend(topics)
            errors = [
                None,
                Exception("KafkaError{code=TOPIC_ALREADY_EXISTS}"),
                Exception("broker gone"),
            ]
            return {t.topic: FakeFuture(errors[i] if i < 3 else None) for i, t in enumerate(topics)}

    monkeypatch.setattr(confluent_kafka.admin, "AdminClient", Admin)
    assert cli.main(["create-topics", "--partitions", "2"]) == 1
    captured = capsys.readouterr()
    assert captured.out.count("created ") == 3 and captured.out.count("exists  ") == 1
    assert "exists  ops.alert.fired.dlt" in captured.out
    assert "failed  ops.incident.updated: broker gone" in captured.err
    assert {t.topic: t.num_partitions for t in asked}["ops.alert.fired.dlt"] == 1


# ---- entry points ------------------------------------------------------------------------------


def test_module_entry_point(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["incident_agents", "-v", "scenarios"])
    sys.modules.pop("incident_agents.__main__", None)
    with pytest.raises(SystemExit) as stop:
        runpy.run_module("incident_agents", run_name="__main__")
    assert stop.value.code == 0
    assert "s01-bad-deploy-checkout" in capsys.readouterr().out


def test_the_scenario_generator_writes_and_checks(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(generate_scenarios, "OUT", tmp_path)
    assert generate_scenarios.main(["--check"]) == 1  # nothing written yet
    assert "out of date" in capsys.readouterr().err
    assert generate_scenarios.main([]) == 0
    n = len(generate_scenarios.SCENARIOS)
    assert f"{n} scenarios written" in capsys.readouterr().out
    assert len(list(tmp_path.glob("*.yaml"))) == n
    first = sorted(tmp_path.glob("*.yaml"))[0].read_text()
    assert first.startswith("# Generated by scripts/generate_scenarios.py")
    assert generate_scenarios.main(["--check"]) == 0
    (tmp_path / "s99-extra.yaml").write_text("id: extra\n")
    assert generate_scenarios.main(["--check"]) == 1
    assert "unexpected: ['s99-extra.yaml']" in capsys.readouterr().err


def test_the_committed_scenarios_match_the_generator(capsys):
    assert generate_scenarios.main(["--check"]) == 0
    assert "scenarios checked in" in capsys.readouterr().out
