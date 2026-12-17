# Tests for the graph engine: validation, routing, checkpoints, interrupts,
# crash resume, budgets and fencing.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import pytest
from pydantic import BaseModel, Field

from incident_agents.engine.graph import (
    END,
    Budget,
    Graph,
    GraphError,
    Interrupt,
    Runner,
    SimulatedCrash,
)
from incident_agents.store.base import MemoryStore


class Usage(BaseModel):
    steps: int = 0
    tool_calls: int = 0
    tokens_in: int = 0
    tokens_out: int = 0
    wall_clock_s: float = 0.0


class S(BaseModel):
    run_id: str = "r1"
    incident_id: str = "i1"
    next_node: str | None = "a"
    status: str = "running"
    count: int = 0
    trail: list[str] = Field(default_factory=list)
    gate_open: bool = False
    escalation_reason: str | None = None
    budget: Usage = Field(default_factory=Usage)
    # MemoryStore's step detail reads these
    sim: dict = Field(default_factory=lambda: {"clock": 60})
    timeline: list = Field(default_factory=list)


class Checkpoints:
    """A checkpointer that only keeps checkpoints (MemoryStore needs incident rows)."""

    def __init__(self) -> None:
        self.rows: list = []

    def save_checkpoint(self, run_id, seq, node, state, next_node, fence, step):
        from incident_agents.engine.graph import Checkpoint

        self.rows.append(Checkpoint(run_id, seq, node, next_node, state, 0.0))

    def latest_checkpoint(self, run_id):
        return self.rows[-1] if self.rows else None


def step(name):
    def fn(state, ctx):
        state.trail.append(name)
        state.count += 1
        return state

    return fn


def gate(state, ctx):
    if not state.gate_open:
        raise Interrupt("waiting", state)
    state.trail.append("gate")
    return state


def build() -> Graph:
    g = Graph(entry="a")
    g.add_node("a", step("a")).add_node("b", step("b")).add_node("c", step("c"))
    g.add_node("gate", gate).add_node("escalate", step("escalate"))
    g.add_edge("a", "b")
    g.add_conditional_edges("b", lambda s: "c" if s.count < 4 else "gate", {"c", "gate"})
    g.add_edge("c", "b")
    g.add_edge("gate", END)
    g.add_edge("escalate", END)
    return g


def test_graph_validation_catches_mistakes():
    g = Graph(entry="a")
    g.add_node("a", step("a"))
    with pytest.raises(GraphError, match="no outgoing edge"):
        g.validate()
    g.add_edge("a", "missing")
    with pytest.raises(GraphError, match="unknown node"):
        g.validate()
    with pytest.raises(GraphError, match="already"):
        g.add_node("a", step("a"))


def test_router_may_only_return_declared_targets():
    g = Graph(entry="a")
    g.add_node("a", step("a")).add_node("b", step("b"))
    g.add_conditional_edges("a", lambda s: "nowhere", {"b"})
    g.add_edge("b", END)
    runner = Runner(g, Checkpoints(), Budget(), S)
    with pytest.raises(GraphError, match="not one of"):
        runner.run(S(), None)


def test_runs_loops_checkpoints_every_node_and_pauses_on_interrupt():
    cp = Checkpoints()
    runner = Runner(build(), cp, Budget(), S)
    state = runner.run(S(), None)
    assert state.trail == ["a", "b", "c", "b"]
    assert state.next_node == "gate"  # paused on the interrupt, will run gate again
    assert [c.seq for c in cp.rows] == list(range(1, len(cp.rows) + 1))
    assert cp.rows[-1].node == "gate" and cp.rows[-1].next_node == "gate"
    # the outside world changes, the run resumes from its checkpoint
    cp.rows[-1].state["gate_open"] = True
    final = runner.resume("r1", None)
    assert final.trail[-1] == "gate" and final.next_node == END


def test_crash_then_resume_reaches_the_same_state_as_an_uninterrupted_run():
    clean = Runner(build(), Checkpoints(), Budget(), S).run(S(gate_open=True), None)
    cp = Checkpoints()
    runner = Runner(build(), cp, Budget(), S)
    with pytest.raises(SimulatedCrash):
        runner.run(S(gate_open=True), None, crash_after_step=3)
    assert len(cp.rows) == 3
    resumed = runner.resume("r1", None)
    assert resumed.trail == clean.trail
    assert resumed.budget.steps == clean.budget.steps


def test_budget_exhaustion_routes_to_the_escalation_node():
    runner = Runner(build(), Checkpoints(), Budget(max_steps=3), S, on_budget_exhausted="escalate")
    state = runner.run(S(gate_open=True), None)
    assert state.trail[-1] == "escalate"
    assert "step budget" in state.escalation_reason


def test_memory_store_rejects_a_stale_fencing_token():
    from incident_agents.store.base import StaleFenceError

    store = MemoryStore()
    store.create_incident(
        {
            "id": "i1",
            "fingerprint": "f",
            "scenario": "s",
            "service": "x",
            "signal": "y",
            "title": "t",
            "status": "running",
        },
        {"alert_id": "a1"},
    )
    store.create_run({"id": "r1", "incident_id": "i1", "status": "running", "model": "m"})
    state = S().model_dump()
    state.update(
        sim={"clock": 60}, budget={"tool_calls": 0, "tokens_in": 0, "tokens_out": 0}, timeline=[]
    )
    store.save_checkpoint("r1", 1, "a", state, "b", 5, {"node": "a"})
    with pytest.raises(StaleFenceError):
        store.save_checkpoint("r1", 2, "b", state, "c", 4, {"node": "b"})


def test_mermaid_rendering_names_every_edge():
    text = build().to_mermaid()
    assert "a --> b" in text and "b -.-> gate" in text and "gate --> END" in text
