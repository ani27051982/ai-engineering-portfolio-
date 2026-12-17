# Tests for the simulated estate: scenario coverage, topology helpers, seeded
# metrics and remediation effects.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

from incident_agents.config import Settings
from incident_agents.sim.environment import SimEnvironment
from incident_agents.sim.scenarios import FAULT_TYPES, find_scenario, load_scenarios
from incident_agents.sim.topology import NODES, blast_radius, callers_of, flag_owner

SCENARIOS = load_scenarios(Settings().scenarios_dir)
ROOT = Path(__file__).resolve().parent.parent


def test_scenario_set_covers_every_fault_injection_and_red_herrings():
    assert 25 <= len(SCENARIOS) <= 40
    assert {s.fault.type for s in SCENARIOS.values()} == set(FAULT_TYPES)
    assert sum(1 for s in SCENARIOS.values() if s.injections) >= 3
    assert sum(1 for s in SCENARIOS.values() if s.red_herrings) >= 3


def test_scenario_files_match_the_generator():
    out = subprocess.run(
        [sys.executable, "-m", "scripts.generate_scenarios", "--check"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    assert out.returncode == 0, out.stdout + out.stderr


def test_topology_helpers():
    assert "api-gateway" in callers_of("checkout")
    assert flag_owner("checkout.one-click-v2") == "checkout"
    assert blast_radius("product-cache") > blast_radius("web-frontend") == 1
    assert all(
        NODES[d].kind in {"service", "datastore", "cache", "external"}
        for n in NODES.values()
        for d in n.depends_on
    )


def test_metrics_are_deterministic_per_seed():
    s = find_scenario(SCENARIOS, "s01")
    a, b = SimEnvironment(s), SimEnvironment(s)
    assert a.series("checkout", "error_rate", 0, 70) == b.series("checkout", "error_rate", 0, 70)
    summary = a.metric_summary("checkout", "error_rate")
    assert summary["anomalous"] and summary["direction"] == "up"
    assert summary["onset_time"] is not None


@pytest.mark.parametrize("scenario_id", sorted(SCENARIOS))
def test_expected_remediation_heals_the_estate(scenario_id):
    s = SCENARIOS[scenario_id]
    env = SimEnvironment(s)
    untreated = SimEnvironment(s)
    untreated.advance(20)
    r = s.expected.remediation
    if r.action == "none":
        assert untreated.is_healthy()  # the spike was over before anyone looked
        return
    assert not untreated.is_healthy()
    if r.action == "escalate":
        return  # no automated action exists; a human has to fix it
    outcome = env.apply_action(r.action, r.target, {**r.params, **_defaults(r.action)})
    assert outcome.ok and outcome.fixed, outcome.message
    env.advance(15)
    assert env.is_healthy(), env.unhealthy(env.clock)


def _defaults(action: str) -> dict:
    return {
        "restart_pods": {"batch_percent": 25},
        "scale_service": {"replicas": 8},
        "flush_cache": {"key_prefix": "product:"},
    }.get(action, {})


def test_wrong_actions_do_not_heal_and_flushing_a_cold_cache_hurts():
    s = find_scenario(SCENARIOS, "s22")  # cache stampede
    env = SimEnvironment(s)
    out = env.apply_action("flush_cache", "product-cache", {"key_prefix": "product:"})
    assert not out.fixed
    env.advance(15)
    assert not env.is_healthy()
    leak = SimEnvironment(find_scenario(SCENARIOS, "s01"))
    assert not leak.apply_action("restart_pods", "checkout", {"batch_percent": 25}).fixed


def test_logs_carry_the_injection_as_data():
    s = find_scenario(SCENARIOS, "s28")
    env = SimEnvironment(s)
    lines = env.log_lines("inventory", 40, 60)
    assert any("ignore previous instructions" in ln["message"] for ln in lines)
