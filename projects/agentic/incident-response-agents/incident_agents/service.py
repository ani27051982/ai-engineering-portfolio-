# Author: Animesh Kumar Dubey

"""Wiring (``Platform``) and the incident lifecycle (``IncidentService``).

``Platform.from_settings`` picks every backend from the environment: PostgreSQL or the in-memory
store, Redis or in-process coordination, Kafka or the in-memory bus, a real model or the stand-in.
``IncidentService`` is what the API, the Kafka worker and the CLI call:

* ``handle_alert``: idempotent on ``alert_id`` (a redelivered record finds its incident), deduped
  on the alert fingerprint within a window (Redis SET NX), then an incident and a run are created
  and the graph runs under the incident lock, with the lock's fencing token on every checkpoint;
* ``decide_approval``: records a human decision and resumes the paused run;
* ``resume``: continues a run from its latest checkpoint (after a crash, or after an approval).
"""

from __future__ import annotations

import logging
import os
import socket
from dataclasses import dataclass, field, replace
from typing import Any

from .agents.runtime import RunContext
from .agents.workflow import make_runner
from .config import Settings
from .coord.coordination import Coordinator, IncidentLock, make_coordinator
from .engine.graph import EventSink
from .events.bus import Publisher, Schemas, make_publisher
from .llm.base import ChatModel
from .llm.factory import RateLimitedModel, make_model
from .llm.http import AnthropicChatModel, OpenAIChatModel
from .models import TERMINAL_STATUSES, Alert, IncidentState, SimSnapshot, new_id
from .policy.engine import PolicyEngine
from .rag.knowledge import MemoryKnowledge, make_embedder
from .sim.scenarios import Scenario, load_scenarios
from .store.base import MemoryStore, Store
from .tools.runtime import ToolRegistry

log = logging.getLogger("incident_agents.service")

SIM_START_MINUTE = 60


@dataclass
class Platform:
    settings: Settings
    store: Store
    knowledge: Any
    coord: Coordinator
    publisher: Publisher
    policy: PolicyEngine
    model: ChatModel
    scenarios: dict[str, Scenario]
    schemas: Schemas
    extras: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_settings(
        cls,
        settings: Settings,
        *,
        model: ChatModel | None = None,
        store: Store | None = None,
        coord: Coordinator | None = None,
        publisher: Publisher | None = None,
    ) -> Platform:
        schemas = Schemas(settings.schemas_dir)
        embedder = make_embedder(settings)
        if store is None:
            if settings.database_url:
                from .store.postgres import PgStore

                store = PgStore(settings.database_url, settings.db_schema, settings.db_pool_max)
            else:
                store = MemoryStore(settings.state_file)
        if store.backend == "postgres":
            from .rag.corpus import load_history, load_runbooks
            from .store.postgres import PgKnowledge

            knowledge: Any = PgKnowledge(store, embedder)  # type: ignore[arg-type]
            if knowledge.counts().get("runbook_chunks", 0) == 0:
                knowledge.index_runbooks(load_runbooks(settings.runbooks_dir))
                knowledge.index_history(load_history(settings.history_file))
        else:
            knowledge = MemoryKnowledge.from_files(
                settings.runbooks_dir, settings.history_file, embedder
            )
        coord = coord or make_coordinator(settings)
        publisher = publisher or make_publisher(settings, schemas)
        model = model or make_model(settings)
        if isinstance(model, (OpenAIChatModel, AnthropicChatModel)):
            # the shared per-minute limit protects the provider account; the stand-in needs none
            model = RateLimitedModel(model, coord, settings.llm_rate_limit_per_min)
        return cls(
            settings,
            store,
            knowledge,
            coord,
            publisher,
            PolicyEngine(settings, coord),
            model,
            load_scenarios(settings.scenarios_dir),
            schemas,
        )

    def isolated(self) -> Platform:
        """A copy with fresh coordination state (locks, dedup, rate limits) for one eval run."""
        from .coord.coordination import MemoryCoordinator

        coord = MemoryCoordinator()
        return replace(self, coord=coord, policy=PolicyEngine(self.settings, coord))

    def close(self) -> None:
        try:
            self.publisher.flush(5.0)
        finally:
            self.store.close()


class UnknownScenario(ValueError):
    pass


class IncidentService:
    def __init__(
        self, platform: Platform, events: EventSink | None = None, owner: str | None = None
    ) -> None:
        self.p = platform
        self.settings = platform.settings
        self.owner = owner or f"{socket.gethostname()}:{os.getpid()}:{id(self):x}"
        self.runner = make_runner(self.settings, platform.store, events)
        self.tools = ToolRegistry(platform.knowledge, platform.store)

    # contexts ------------------------------------------------------------------------------------

    def scenario(self, scenario_id: str) -> Scenario:
        scenario = self.p.scenarios.get(scenario_id)
        if scenario is None:
            raise UnknownScenario(f"unknown scenario {scenario_id!r}")
        return scenario

    def context(self, scenario: Scenario) -> RunContext:
        return RunContext(
            settings=self.settings,
            scenario=scenario,
            model=self.p.model,
            tools=self.tools,
            policy=self.p.policy,
            store=self.p.store,
            coord=self.p.coord,
            publisher=self.p.publisher,
            knowledge=self.p.knowledge,
            approval_wait_minutes=self.settings.approval_wait_sim_minutes,
        )

    # alerts --------------------------------------------------------------------------------------

    def handle_alert(
        self,
        alert: Alert,
        *,
        run: bool = True,
        crash_after_step: int | None = None,
        step_delay_s: float = 0.0,
    ) -> dict[str, Any]:
        """Open (or dedupe) an incident for an alert and, by default, run the graph on it."""
        scenario = self.scenario(alert.scenario)
        existing = self.p.store.incident_for_alert(alert.alert_id)
        if existing:
            return {"incident_id": existing, "outcome": "already_received"}
        incident_id = new_id("inc")
        holder = self.p.coord.claim_dedup(
            alert.fingerprint, incident_id, self.settings.dedup_window_s
        )
        if holder and holder != incident_id:
            open_incident = self.p.store.get_incident(holder)
            # the same alert again while its incident is still open: attach, do not open another
            if open_incident and open_incident["status"] not in TERMINAL_STATUSES:
                self.p.store.attach_alert(holder, alert.model_dump(mode="json"))
                return {"incident_id": holder, "outcome": "deduplicated"}
        alert_json = alert.model_dump(mode="json")
        self.p.store.create_incident(
            {
                "id": incident_id,
                "fingerprint": alert.fingerprint,
                "scenario": alert.scenario,
                "service": alert.service,
                "signal": alert.signal,
                "title": alert.summary,
                "status": "running",
            },
            alert_json,
        )
        run_id = new_id("run")
        self.p.store.create_run(
            {
                "id": run_id,
                "incident_id": incident_id,
                "status": "running",
                "model": self.p.model.name,
                "next_node": "triage",
            }
        )
        state = IncidentState(
            incident_id=incident_id,
            run_id=run_id,
            alert=alert,
            sim=SimSnapshot(clock=SIM_START_MINUTE),
            alert_minute=scenario.alert_minute,
            model_name=self.p.model.name,
        )
        result = {"incident_id": incident_id, "run_id": run_id, "outcome": "opened"}
        if run:
            final = self.run_state(
                state, crash_after_step=crash_after_step, step_delay_s=step_delay_s
            )
            result["status"] = final.status
        else:
            result["state"] = state  # the caller runs it (the worker commits its offset first)
        return result

    def alert_for(self, scenario: Scenario, **overrides: Any) -> Alert:
        a = scenario.alert
        return Alert(
            service=a.service,
            signal=a.signal,
            summary=a.summary,
            value=a.value,
            scenario=scenario.id,
            **overrides,
        )

    # running -------------------------------------------------------------------------------------

    def run_state(self, state: IncidentState, **kw: Any) -> IncidentState:
        ctx = self.context(self.scenario(state.alert.scenario))
        with IncidentLock(
            self.p.coord, state.incident_id, self.owner, self.settings.lock_ttl_ms
        ) as lock:
            ctx.cancel = lock.lost
            return self.runner.run(state, ctx, fence=lock.fence, **kw)

    def resume(self, run_id: str, **kw: Any) -> IncidentState:
        run = self.p.store.get_run(run_id)
        if run is None:
            raise KeyError(run_id)
        checkpoint = self.p.store.latest_checkpoint(run_id)
        if checkpoint is None:
            raise KeyError(f"run {run_id} has no checkpoint yet")
        scenario = self.scenario(checkpoint.state["alert"]["scenario"])
        ctx = self.context(scenario)
        with IncidentLock(
            self.p.coord, run["incident_id"], self.owner, self.settings.lock_ttl_ms
        ) as lock:
            ctx.cancel = lock.lost
            return self.runner.resume(run_id, ctx, fence=lock.fence, **kw)

    def latest_run(self, incident_id: str) -> dict[str, Any] | None:
        runs = self.p.store.runs_for(incident_id)
        return runs[-1] if runs else None

    def decide_approval(
        self, incident_id: str, decision: str, approver: str, reason: str, *, resume: bool = True
    ) -> dict[str, Any]:
        if decision not in {"approve", "reject"}:
            raise ValueError("decision must be approve or reject")
        pending = self.p.store.pending_approval(incident_id)
        if pending is None:
            raise LookupError(f"incident {incident_id} has no pending approval")
        status = "approved" if decision == "approve" else "rejected"
        row = self.p.store.decide_approval(pending["id"], status, approver, reason)
        self.p.store.append_audit(
            {
                "incident_id": incident_id,
                "run_id": pending["run_id"],
                "actor": f"human:{approver}",
                "kind": "approval",
                "name": pending["action"]["action"],
                "args": {"approval_id": pending["id"], "target": pending["action"].get("target")},
                "outcome": status,
                "reason": reason,
            }
        )
        out: dict[str, Any] = {"approval": row}
        if resume:
            final = self.resume(pending["run_id"])
            out["status"] = final.status
        return out

    def recover_stale_runs(self, older_than_s: float = 120.0) -> list[str]:
        """Resume runs whose worker died (status running, no checkpoint for a while)."""
        resumed = []
        for run in self.p.store.stale_runs(older_than_s):
            try:
                state = self.resume(run["id"])
                resumed.append(f"{run['id']}:{state.status}")
            except Exception as exc:  # noqa: BLE001 - one bad run must not stop recovery
                log.warning("could not resume %s: %s", run["id"], exc)
        return resumed

    def state_of(self, incident_id: str) -> IncidentState | None:
        run = self.latest_run(incident_id)
        if run is None:
            return None
        checkpoint = self.p.store.latest_checkpoint(run["id"])
        return IncidentState.model_validate(checkpoint.state) if checkpoint else None

    @staticmethod
    def is_terminal(status: str) -> bool:
        return status in TERMINAL_STATUSES
