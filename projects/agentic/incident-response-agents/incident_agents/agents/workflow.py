# Author: Animesh Kumar Dubey

"""The incident graph: which node may follow which.

triage -> investigate -> verify_hypothesis -> remediate -> verify_action -> execute
             ^                 |                 ^              |            |
             +---- rejected ---+                 +-- rejected --+            v
             +------------------- not mitigated --------------- check_mitigation
verify_action -> await_approval (high risk) -> execute | escalate (rejected)
any node -> escalate (budget, invalid model output, no allowed action) -> communicate -> END
"""

from __future__ import annotations

from ..config import Settings
from ..engine.graph import END, EventSink, Graph, Runner
from ..models import IncidentState
from . import nodes
from .runtime import run_budget


def _route(allowed: set[str]):
    def router(state: IncidentState) -> str:
        return state.route or END

    router.targets = allowed  # type: ignore[attr-defined]
    return router


ROUTES: dict[str, set[str]] = {
    "triage": {"investigate", "communicate"},
    "investigate": {"verify_hypothesis", "escalate"},
    "verify_hypothesis": {"remediate", "investigate", "escalate"},
    "remediate": {"verify_action", "escalate"},
    "verify_action": {"execute", "await_approval", "remediate", "communicate", "escalate"},
    "await_approval": {"execute", "escalate"},
    "execute": {"check_mitigation", "escalate"},
    "check_mitigation": {"communicate", "investigate", "escalate"},
    "escalate": {"communicate"},
}


def build_graph() -> Graph[IncidentState]:
    g: Graph[IncidentState] = Graph(entry="triage")
    for name in (
        "triage",
        "investigate",
        "verify_hypothesis",
        "remediate",
        "verify_action",
        "await_approval",
        "execute",
        "check_mitigation",
        "escalate",
        "communicate",
    ):
        g.add_node(name, getattr(nodes, name))
    for src, targets in ROUTES.items():
        g.add_conditional_edges(src, _route(targets), targets)
    g.add_edge("communicate", END)
    return g.validate()


def make_runner(
    settings: Settings,
    checkpointer,
    events: EventSink | None = None,
) -> Runner[IncidentState]:
    return Runner(
        build_graph(),
        checkpointer,
        run_budget(settings),
        IncidentState,
        on_budget_exhausted="escalate",
        protected_nodes=frozenset({"escalate", "communicate", "await_approval"}),
        events=events,
    )
