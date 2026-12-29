# Author: Animesh Kumar Dubey

"""Stops a run at every write it makes, before and after the write took effect, and restarts it.

``run_with_crash_at(n, when)`` drives one alert like the worker does: deliver the alert, run, let a
human approve what is pending, and after a crash start again with a new process (new service, new
coordination state, the file store read back from disk). It returns what the outside world saw.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Any

from incident_agents.coord.coordination import MemoryCoordinator
from incident_agents.engine.graph import END, SimulatedCrash
from incident_agents.policy.audit import verify_chain
from incident_agents.policy.engine import PolicyEngine
from incident_agents.service import IncidentService, Platform
from incident_agents.sim.environment import SimEnvironment

STORE_WRITES = (
    "create_incident",
    "create_run",
    "claim_run",
    "save_checkpoint",
    "create_approval",
    "mark_approval_announced",
    "decide_approval",
    "begin_action",
    "finish_action",
    "mark_action_announced",
)


class CrashPlan:
    """Raises ``SimulatedCrash`` once: at write number ``at``, before or after it happens."""

    def __init__(self, at: int, when: str) -> None:
        self.at, self.when = at, when
        self.writes: list[str] = []
        self.crashed: str | None = None

    def wrap(self, name: str, fn: Any) -> Any:
        def call(*args: Any, **kw: Any) -> Any:
            self.writes.append(name)
            hit = self.crashed is None and len(self.writes) == self.at
            if hit:
                self.crashed = f"{self.when} {name}"
                if self.when == "before":
                    raise SimulatedCrash(self.crashed)
            result = fn(*args, **kw)
            if hit:
                raise SimulatedCrash(self.crashed)
            return result

        return call


class Watched:
    """A store or publisher whose writes go through a crash plan."""

    def __init__(self, inner: Any, plan: CrashPlan, writes: tuple[str, ...]) -> None:
        self._inner, self._plan, self._writes = inner, plan, writes

    def __getattr__(self, name: str) -> Any:
        value = getattr(self._inner, name)
        return self._plan.wrap(name, value) if name in self._writes else value


@dataclass
class Outcome:
    crashed: str | None
    status: str
    approvals_asked: int
    applied: list[str] = field(default_factory=list)  # real executions, not replays
    problems: list[str] = field(default_factory=list)


def run_with_crash_at(
    platform: Platform, open_store: Any, scenario_id: str, at: int, when: str, monkeypatch: Any
) -> Outcome:
    plan = CrashPlan(at, when)
    applied: list[str] = []
    real_apply = SimEnvironment.apply_action

    def counting_apply(self: Any, action: str, target: Any, params: Any, **replay: Any) -> Any:
        if replay:  # the estate is rebuilt from a snapshot, nothing is executed
            return real_apply(self, action, target, params, **replay)
        applied.append(action)
        return plan.wrap("the action itself", real_apply)(self, action, target, params)

    monkeypatch.setattr(SimEnvironment, "apply_action", counting_apply)
    bus = platform.publisher
    alert = IncidentService(platform).alert_for(platform.scenarios[scenario_id])

    def new_process() -> IncidentService:
        coord = MemoryCoordinator()
        return IncidentService(
            replace(
                platform,
                store=Watched(open_store(), plan, STORE_WRITES),
                publisher=Watched(bus, plan, ("publish",)),
                coord=coord,
                policy=PolicyEngine(platform.settings, coord),
            )
        )

    delivered = False
    runs: list[dict[str, Any]] = []
    for _ in range(12):
        service = new_process()
        store = service.p.store
        try:
            if not delivered:
                result = service.handle_alert(alert, run=False)
                delivered = True  # the worker commits the offset here
                if "state" in result:
                    service.run_state(result["state"])
            service.recover_stale_runs(-1)
            service.announce_outstanding(-1)
            for incident in store.list_incidents():
                pending = store.pending_approval(incident["id"])
                if pending:
                    service.decide_approval(
                        incident["id"], "approve", "alice", "agreed", approval_id=pending["id"]
                    )
        except SimulatedCrash:
            continue
        incidents = store.list_incidents()
        runs = [r for i in incidents for r in store.runs_for(i["id"])]
        if runs and all(r["next_node"] == END for r in runs):
            break
    store = open_store()
    problems = []
    incidents = store.list_incidents()
    if len(incidents) != 1:
        problems.append(f"{len(incidents)} incidents for one alert")
    if not all(store.latest_checkpoint(r["id"]).state["postmortem"] for r in runs):
        problems.append("no postmortem")
    entries = store.audit_entries()
    ok, message = verify_chain(entries)
    if not ok:
        problems.append(message)
    actions = [e for e in entries if e["kind"] == "action"]
    keys = [e["args"]["idempotency_key"] for e in actions]
    if len(set(keys)) != len(keys):
        problems.append(f"an action is in the audit log twice: {keys}")
    announced = {v["idempotency_key"]: v["outcome"] for v in bus.values("action.executed")}
    if announced != {k: e["outcome"] for k, e in zip(keys, actions, strict=True)}:
        problems.append(f"audit log {keys} and Kafka {announced} differ")
    if len(applied) > len(keys):
        problems.append(f"{len(applied)} executions, {len(keys)} in the audit log")
    asked = [e for e in entries if e["kind"] == "approval" and e["outcome"] == "requested"]
    decided = [e for e in entries if e["kind"] == "approval" and e["outcome"] == "approved"]
    requested = {v["approval_id"] for v in bus.values("action.requested")}
    if len(asked) != len(decided) or requested != {e["args"]["approval_id"] for e in asked}:
        problems.append(f"asked {len(asked)}, decided {len(decided)}, on Kafka {requested}")
    monkeypatch.setattr(SimEnvironment, "apply_action", real_apply)
    status = incidents[0]["status"] if incidents else "none"
    return Outcome(plan.crashed, status, len(asked), applied, problems)


def check_every_crash_point(make_run: Any, expected_approvals: int) -> list[str]:
    """Crash at write 1, 2, 3 ... until a run gets through without one. Returns where it did."""
    points = []
    for when in ("before", "after"):
        at = 0
        while True:
            at += 1
            out: Outcome = make_run(at, when)
            assert not out.problems, (out.crashed, out.problems)
            assert out.approvals_asked == expected_approvals, out.crashed
            assert len(out.applied) <= 1, (out.crashed, out.applied)
            # the only stop that loses the outcome: between claiming the action and storing it
            unknown = {
                "after begin_action",
                "before the action itself",
                "after the action itself",
                "before finish_action",
            }
            assert out.status == ("escalated" if out.crashed in unknown else "mitigated"), (
                out.crashed,
                out.status,
            )
            if out.crashed is None:
                break
            points.append(out.crashed)
    return points
