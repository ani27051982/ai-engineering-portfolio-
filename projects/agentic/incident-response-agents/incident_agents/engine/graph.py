# Author: Animesh Kumar Dubey

"""A small, readable state-graph engine (in the spirit of LangGraph, written out in full).

* A ``Graph`` has named nodes, plain edges and conditional edges (a router function that looks at
  the state and names the next node). It is validated before it runs: every edge must point at a
  known node and every router may only return one of the targets it declared.
* A node is a function ``(state, ctx) -> state``. It receives a deep copy of the typed state (a
  pydantic model) and returns the new state; it never mutates shared state in place.
* The ``Runner`` executes node after node and saves a checkpoint (the whole state as JSON) after
  every node, together with a step record for the trace. ``resume`` loads the latest checkpoint
  and continues from the node it names, so a run survives a crash of its process: at most the node
  that was running when the process died is executed again. Nodes with side effects therefore
  carry an idempotency key (see the execute node).
* Budgets (steps, tool calls, tokens, wall clock) are checked before every node; when one is
  exhausted the run is routed to a configured node (escalate to a human) instead of continuing.
* A node may raise ``Interrupt`` to pause the run, for example while it waits for a human approval.
  The state is checkpointed with the interrupted node as the next node, and ``resume`` runs that
  node again once the outside world has changed.
* Before every node the runner looks at two events of the context: ``cancel`` (the incident lock is
  lost, another worker owns the run now) ends it with ``LockLost``, ``stop`` (this process shuts
  down) with ``RunStopped``. Neither writes a checkpoint: the next owner continues from the last.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Generic, Protocol, TypeVar

from pydantic import BaseModel

END = "__end__"

S = TypeVar("S", bound=BaseModel)
NodeFn = Callable[[Any, Any], Any]
Router = Callable[[Any], str]


class GraphError(RuntimeError):
    pass


class Interrupt(Exception):
    """Raised by a node to pause the run; ``state`` is what gets checkpointed."""

    def __init__(self, reason: str, state: BaseModel) -> None:
        super().__init__(reason)
        self.reason = reason
        self.state = state


class RunInterrupted(RuntimeError):
    """This process stops driving the run; the last checkpoint is where another one continues."""


class LockLost(RunInterrupted):
    """The incident lock was lost, so another worker may already own the run."""


class RunStopped(RunInterrupted):
    """The process is shutting down."""


def check_interrupted(ctx: Any) -> None:
    """Raise if this process should no longer work on the run (see ``RunContext``)."""
    cancel, stop = getattr(ctx, "cancel", None), getattr(ctx, "stop", None)
    if cancel is not None and cancel.is_set():
        raise LockLost("the incident lock was lost")
    if stop is not None and stop.is_set():
        raise RunStopped("the process is shutting down")


class SimulatedCrash(BaseException):
    """Raised by the runner's crash hook (tests and demos). BaseException so nothing catches it."""


@dataclass(frozen=True)
class Checkpoint:
    run_id: str
    seq: int
    node: str
    next_node: str | None
    state: dict[str, Any]
    created_at: float


class Checkpointer(Protocol):
    def save_checkpoint(
        self,
        run_id: str,
        seq: int,
        node: str,
        state: dict[str, Any],
        next_node: str | None,
        fence: int | None,
        step: dict[str, Any],
    ) -> None: ...

    def latest_checkpoint(self, run_id: str) -> Checkpoint | None: ...


class Graph(Generic[S]):
    def __init__(self, entry: str) -> None:
        self.entry = entry
        self.nodes: dict[str, NodeFn] = {}
        self.edges: dict[str, str] = {}
        self.routers: dict[str, tuple[Router, frozenset[str]]] = {}

    def add_node(self, name: str, fn: NodeFn) -> Graph[S]:
        if name in self.nodes or name == END:
            raise GraphError(f"node {name!r} already defined or reserved")
        self.nodes[name] = fn
        return self

    def add_edge(self, src: str, dst: str) -> Graph[S]:
        if src in self.edges or src in self.routers:
            raise GraphError(f"node {src!r} already has an outgoing edge")
        self.edges[src] = dst
        return self

    def add_conditional_edges(self, src: str, router: Router, targets: set[str]) -> Graph[S]:
        if src in self.edges or src in self.routers:
            raise GraphError(f"node {src!r} already has an outgoing edge")
        self.routers[src] = (router, frozenset(targets))
        return self

    def validate(self) -> Graph[S]:
        known = set(self.nodes) | {END}
        if self.entry not in self.nodes:
            raise GraphError(f"entry node {self.entry!r} is not defined")
        for src, dst in self.edges.items():
            if src not in self.nodes or dst not in known:
                raise GraphError(f"edge {src} -> {dst} names an unknown node")
        for src, (_, targets) in self.routers.items():
            if src not in self.nodes or not targets <= known:
                raise GraphError(
                    f"conditional edges of {src} name unknown nodes: {sorted(targets - known)}"
                )
        for name in self.nodes:
            if name not in self.edges and name not in self.routers:
                raise GraphError(f"node {name!r} has no outgoing edge (add an edge to END)")
        return self

    def next_node(self, src: str, state: S) -> str:
        if src in self.edges:
            return self.edges[src]
        router, targets = self.routers[src]
        target = router(state)
        if target not in targets:
            raise GraphError(f"router of {src} returned {target!r}, not one of {sorted(targets)}")
        return target

    def to_mermaid(self) -> str:
        lines = ["flowchart TD"]
        for src, dst in self.edges.items():
            lines.append(f"    {src} --> {dst.replace(END, 'END')}")
        for src, (_, targets) in self.routers.items():
            for dst in sorted(targets):
                lines.append(f"    {src} -.-> {dst.replace(END, 'END')}")
        return "\n".join(lines)


@dataclass(frozen=True)
class Budget:
    max_steps: int = 40
    max_tool_calls: int = 30
    max_tokens: int = 120_000
    max_wall_clock_s: float = 300.0

    def exceeded(self, usage: Any) -> str | None:
        """Checked before every node."""
        if usage.steps >= self.max_steps:
            return f"step budget ({self.max_steps}) exhausted"
        if usage.tool_calls > self.max_tool_calls:
            return f"tool call budget ({self.max_tool_calls}) exhausted"
        return self.exceeded_within_node(usage)

    def exceeded_within_node(self, usage: Any) -> str | None:
        """Checked before every model call, since one node can make many of them."""
        if usage.tokens_in + usage.tokens_out > self.max_tokens:
            return f"token budget ({self.max_tokens}) exhausted"
        if usage.wall_clock_s > self.max_wall_clock_s:
            return f"wall clock budget ({self.max_wall_clock_s:.0f} s) exhausted"
        return None


EventSink = Callable[[str, dict[str, Any]], None]


class Runner(Generic[S]):
    """Runs a graph over a state, checkpointing after every node."""

    def __init__(
        self,
        graph: Graph[S],
        checkpointer: Checkpointer,
        budget: Budget,
        state_type: type[S],
        *,
        on_budget_exhausted: str | None = None,
        protected_nodes: frozenset[str] = frozenset(),
        events: EventSink | None = None,
    ) -> None:
        self.graph = graph.validate()
        self.checkpointer = checkpointer
        self.budget = budget
        self.state_type = state_type
        self.on_budget_exhausted = on_budget_exhausted
        self.protected_nodes = protected_nodes
        self.events = events or (lambda kind, data: None)

    def run(
        self,
        state: S,
        ctx: Any,
        *,
        fence: int | None = None,
        start_seq: int = 0,
        crash_after_step: int | None = None,
        step_delay_s: float = 0.0,
    ) -> S:
        seq = start_seq
        started = time.monotonic()
        wall_before = state.budget.wall_clock_s  # type: ignore[attr-defined]
        while state.next_node and state.next_node != END:  # type: ignore[attr-defined]
            check_interrupted(ctx)
            node_name: str = state.next_node  # type: ignore[attr-defined]
            reason = self.budget.exceeded(state.budget)  # type: ignore[attr-defined]
            if reason and self.on_budget_exhausted and node_name not in self.protected_nodes:
                state = state.model_copy(deep=True)
                state.escalation_reason = f"budget: {reason}"  # type: ignore[attr-defined]
                node_name = self.on_budget_exhausted
                self.events("budget_exhausted", {"reason": reason, "node": node_name})
            fn = self.graph.nodes[node_name]
            self.events("node_started", {"node": node_name, "seq": seq + 1})
            t0 = time.monotonic()
            interrupted: Interrupt | None = None
            try:
                new_state = fn(state.model_copy(deep=True), ctx)
            except Interrupt as exc:
                interrupted = exc
                new_state = exc.state.model_copy(deep=True)
            duration_ms = (time.monotonic() - t0) * 1000
            new_state.budget.steps += 1  # type: ignore[attr-defined]
            new_state.budget.wall_clock_s = round(  # type: ignore[attr-defined]
                wall_before + time.monotonic() - started, 3
            )
            if interrupted is None:
                new_state.next_node = self.graph.next_node(node_name, new_state)  # type: ignore
            else:
                new_state.next_node = node_name  # type: ignore[attr-defined]
            seq += 1
            step = {
                "node": node_name,
                "duration_ms": round(duration_ms, 2),
                "status": new_state.status,  # type: ignore[attr-defined]
                "next_node": new_state.next_node,  # type: ignore[attr-defined]
                "interrupted": interrupted.reason if interrupted else None,
            }
            self.checkpointer.save_checkpoint(
                state.run_id,
                seq,
                node_name,  # type: ignore[attr-defined]
                new_state.model_dump(mode="json"),
                new_state.next_node,  # type: ignore
                fence,
                step,
            )
            self.events("node_finished", {"seq": seq, **step})
            state = new_state
            if crash_after_step is not None and seq >= crash_after_step:
                raise SimulatedCrash(f"crash injected after step {seq}")
            if interrupted is not None:
                self.events("interrupted", {"node": node_name, "reason": interrupted.reason})
                return state
            if step_delay_s:
                time.sleep(step_delay_s)
        return state

    def resume(
        self,
        run_id: str,
        ctx: Any,
        *,
        fence: int | None = None,
        crash_after_step: int | None = None,
        step_delay_s: float = 0.0,
    ) -> S:
        checkpoint = self.checkpointer.latest_checkpoint(run_id)
        if checkpoint is None:
            raise GraphError(f"run {run_id} has no checkpoint")
        state = self.state_type.model_validate(checkpoint.state)
        self.events("resumed", {"from_seq": checkpoint.seq, "node": checkpoint.next_node})
        return self.run(
            state,
            ctx,
            fence=fence,
            start_seq=checkpoint.seq,
            crash_after_step=crash_after_step,
            step_delay_s=step_delay_s,
        )
