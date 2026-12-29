# Author: Animesh Kumar Dubey

"""Wiring (``Platform``) and the incident lifecycle (``IncidentService``).

``Platform.from_settings`` picks every backend from the environment: PostgreSQL or the in-memory
store, Redis or in-process coordination, Kafka or the in-memory bus, a real model or the stand-in.
``IncidentService`` is what the API, the Kafka worker and the CLI call:

* ``handle_alert``: idempotent on ``alert_id`` (a redelivered record finds its incident), deduped
  on the alert fingerprint within a window (Redis SET NX), then the incident, its alert and its run
  are created in one transaction and the graph runs under the incident lock, with the lock's fencing
  token on every checkpoint;
* ``decide_approval``: records a human decision on one approval and resumes the paused run;
* ``resume``: continues a run from its latest checkpoint, or from its alert when it has none;
* ``recover``: called again and again by the worker (and by the API when it runs the graph itself):
  resumes every run that nobody drives any more and sends the events the broker does not have yet.

A run that has made no progress for ``MAX_RUN_AGE_S`` (a day) is not continued: what it knows is out
of date, so it goes to a human and does not act, whether or not somebody approved the action.
"""

from __future__ import annotations

import hashlib
import logging
import os
import socket
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any

from .agents.nodes import announce_action, announce_approval, audit_record
from .agents.runtime import RunContext, note
from .agents.workflow import make_runner
from .config import Settings
from .coord.coordination import Coordinator, IncidentLock, LockBusy, make_coordinator
from .engine.graph import END, EventSink, RunInterrupted
from .events.bus import Publisher, Schemas, make_publisher
from .llm.base import ChatModel
from .llm.factory import RateLimitedModel, make_model
from .llm.guard import scrub
from .llm.http import AnthropicChatModel, OpenAIChatModel
from .models import TERMINAL_STATUSES, Alert, ApprovalRef, IncidentState, SimSnapshot, new_id
from .outage import is_outage
from .policy.engine import PolicyEngine
from .rag.knowledge import MemoryKnowledge, make_embedder
from .sim.scenarios import Scenario, load_scenarios
from .sim.topology import NODES
from .store.base import ConflictError, MemoryStore, StaleFenceError, Store
from .tools.runtime import ToolRegistry

log = logging.getLogger("incident_agents.service")

SIM_START_MINUTE = 60
STALE_AFTER_S = 60.0  # a run without a checkpoint for this long may have lost its worker
RECOVER_EVERY_S = 15.0
MAX_RECOVERY_PAUSE_S = 600.0  # longest wait before a run that keeps failing is tried again


def _age_s(timestamp: str) -> float:
    return (datetime.now(UTC) - datetime.fromisoformat(timestamp)).total_seconds()


def _hours(seconds: float) -> str:
    return f"{seconds / 3600:.4g} h"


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
        update_index: bool = False,
    ) -> Platform:
        """``update_index``: make the knowledge index in Postgres follow this version's files and
        embedder. Only the API and the worker do; anything else uses the index as it is, and fills
        it only when it is empty."""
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
            if update_index or knowledge.counts()["runbook_chunks"] == 0:
                knowledge.ensure_indexed(
                    load_runbooks(settings.runbooks_dir), load_history(settings.history_file)
                )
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
        """A copy for one eval run that shares nothing with other runs or with the services this
        platform is connected to: its own store, event bus, incident memory and coordination."""
        from .coord.coordination import MemoryCoordinator
        from .events.bus import MemoryBus

        settings = self.settings.with_(state_file=None)
        pristine = self.extras.get("pristine_knowledge")
        if pristine is None:
            pristine = self.extras["pristine_knowledge"] = MemoryKnowledge.from_files(
                settings.runbooks_dir, settings.history_file, self.knowledge.embedder
            )
        coord = MemoryCoordinator()
        return replace(
            self,
            settings=settings,
            store=MemoryStore(),
            knowledge=pristine.copy(),
            coord=coord,
            publisher=MemoryBus(settings, self.schemas),
            policy=PolicyEngine(settings, coord),
        )

    def close(self) -> None:
        try:
            self.publisher.flush(5.0)
        finally:
            self.store.close()


class UnknownScenario(ValueError):
    pass


class UnknownService(ValueError):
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
        self.stop = threading.Event()  # set at shutdown: runs end at their next checkpoint
        self.beat: Callable[[], None] = lambda: None  # told about every bit of progress of a run
        self._retry_at: dict[str, tuple[float, float]] = {}  # run id -> (when, pause)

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
            stop=self.stop,
        )

    # alerts --------------------------------------------------------------------------------------

    def check_alert(self, alert: Alert) -> Scenario:
        if alert.service not in NODES:
            raise UnknownService(f"unknown service {alert.service!r}")
        return self.scenario(alert.scenario)

    def handle_alert(
        self,
        alert: Alert,
        *,
        run: bool = True,
        crash_after_step: int | None = None,
        step_delay_s: float = 0.0,
    ) -> dict[str, Any]:
        """Open (or dedupe) an incident for an alert and, by default, run the graph on it."""
        self.check_alert(alert)
        existing = self.p.store.incident_for_alert(alert.alert_id)
        if existing:
            return {"incident_id": existing, "outcome": "already_received"}
        incident_id = new_id("inc")
        alert_json = alert.model_dump(mode="json")
        holder = self._open_duplicate(alert, incident_id)
        if holder:
            # the same alert again while its incident is still open: attach, do not open another
            self.p.store.attach_alert(holder, alert_json)
            return {"incident_id": holder, "outcome": "deduplicated"}
        run_id = new_id("run")
        try:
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
                self._new_run(run_id, incident_id),
            )
        except ConflictError:  # the same record is being handled twice at this moment
            existing = self.p.store.incident_for_alert(alert.alert_id)
            if existing is None:
                raise
            return {"incident_id": existing, "outcome": "already_received"}
        state = self._initial_state(incident_id, run_id, alert)
        result = {"incident_id": incident_id, "run_id": run_id, "outcome": "opened"}
        if run:
            final = self.run_state(
                state, crash_after_step=crash_after_step, step_delay_s=step_delay_s
            )
            result["status"] = final.status
        else:
            result["state"] = state  # the caller runs it (the worker commits its offset first)
        return result

    def _open_duplicate(self, alert: Alert, incident_id: str) -> str | None:
        """The open incident with the same fingerprint (or the one that it was closed as a
        duplicate of), or None once the window names ``incident_id``: a holder that is closed, or
        was never written, is replaced."""
        window = self.settings.dedup_window_s
        holder = self.p.coord.claim_dedup(alert.fingerprint, incident_id, window)
        while holder and holder != incident_id:
            row, seen = self.p.store.get_incident(holder), {holder}
            while row and row["status"] == "duplicate" and row["duplicate_of"] not in {None, *seen}:
                seen.add(row["duplicate_of"])  # an earlier version could close two for each other
                row = self.p.store.get_incident(row["duplicate_of"])
            if row and row["status"] not in TERMINAL_STATUSES:
                return row["id"]
            holder = self.p.coord.replace_dedup(alert.fingerprint, holder, incident_id, window)
        return None

    def _new_run(self, run_id: str, incident_id: str) -> dict[str, Any]:
        return {
            "id": run_id,
            "incident_id": incident_id,
            "status": "running",
            "model": self.p.model.name,
            "next_node": "triage",
        }

    def _initial_state(self, incident_id: str, run_id: str, alert: Alert) -> IncidentState:
        return IncidentState(
            incident_id=incident_id,
            run_id=run_id,
            alert=alert,
            sim=SimSnapshot(clock=SIM_START_MINUTE),
            alert_minute=self.scenario(alert.scenario).alert_minute,
            model_name=self.p.model.name,
        )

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
        """Drive a run that was just opened."""
        return self.resume(state.run_id, **kw)

    def resume(self, run_id: str, **kw: Any) -> IncidentState:
        """Continue a run from its latest checkpoint; one that has none starts from its alert."""
        state = self._resume(run_id, **kw)
        # Somebody may have decided before the wait was stored and this process let go of the
        # lock; whoever wanted to resume the run then found it busy, so it is done here.
        while state.status == "awaiting_approval" and self._is_decided(state):
            try:
                state = self._resume(run_id, **kw)
            except LockBusy:
                break  # the other one goes on
        return state

    def _is_decided(self, state: IncidentState) -> bool:
        row = self.p.store.get_approval(state.approval.approval_id) if state.approval else None
        return row is not None and row["status"] != "pending"

    def _resume(self, run_id: str, **kw: Any) -> IncidentState:
        run = self.p.store.get_run(run_id)
        if run is None:
            raise KeyError(run_id)
        with IncidentLock(
            self.p.coord,
            run["incident_id"],
            self.owner,
            self.settings.lock_ttl_ms,
            floor=run["fence"],
        ) as lock:
            assert lock.fence is not None
            self.p.store.claim_run(run_id, lock.fence)

            def beat() -> None:
                lock.progress()
                self.beat()

            try:
                return self._drive(run, lock, beat, **kw)
            except (RunInterrupted, StaleFenceError, ConflictError):
                raise  # another worker owns the run, or the next one will
            except Exception as exc:
                if is_outage(exc):
                    raise  # the run stays ``running``; recovery resumes it when the store is back
                log.exception("run %s failed", run_id)
                return self._escalate_failure(run, lock, beat, exc)

    def _drive(
        self, run: dict[str, Any], lock: IncidentLock, beat: Callable[[], None], **kw: Any
    ) -> IncidentState:
        state, seq, since = self._stored_state(run["id"])
        age, limit = _age_s(since), self.settings.max_run_age_s
        # what is left after these nodes takes no action
        if age > limit and state.next_node not in {None, END, "escalate", "communicate"}:
            reason = (
                f"no progress for {_hours(age)}, the limit is {_hours(limit)}: what is known here "
                "is out of date, look at the incident again"
            )
            self._close_approval(state, reason)
            return self._hand_over(state, seq, lock, beat, reason)
        ctx = self._locked_context(state, lock, beat)
        if seq == 0:
            return self.runner.run(state, ctx, fence=lock.fence, **kw)
        return self.runner.resume(run["id"], ctx, fence=lock.fence, **kw)

    def _stored_state(self, run_id: str) -> tuple[IncidentState, int, str]:
        """The latest checkpoint of a run as (state, sequence number, when it was written). A run
        that has none is where its alert left it. Read under the lock."""
        checkpoint, run = self.p.store.latest_checkpoint(run_id), self.p.store.get_run(run_id)
        assert run is not None
        if checkpoint is not None:
            state = IncidentState.model_validate(checkpoint.state)
            return state, checkpoint.seq, run["updated_at"]
        incident = self.p.store.get_incident(run["incident_id"])
        assert incident is not None
        alert = Alert.model_validate(incident["alert"])
        return self._initial_state(incident["id"], run_id, alert), 0, incident["created_at"]

    def _close_approval(self, state: IncidentState, reason: str) -> None:
        """Nobody decided in time: the request ends with the run that asked."""
        row = self.p.store.pending_approval(state.incident_id)
        if row is None or row["run_id"] != state.run_id:
            return
        action = row["action"]
        args = {"approval_id": row["id"], "target": action.get("target")}
        entry = audit_record(state, "policy", "approval", action["action"], args, "expired", reason)
        try:
            self.p.store.decide_approval(row["id"], "rejected", "policy", reason, entry)
        except ConflictError:
            return  # somebody decided at this moment, too late for the action as well
        state.approval = ApprovalRef(
            approval_id=row["id"], status="rejected", approver="policy", reason=reason
        )

    def _locked_context(
        self, state: IncidentState, lock: IncidentLock, beat: Callable[[], None]
    ) -> RunContext:
        ctx = self.context(self.scenario(state.alert.scenario))
        ctx.cancel, ctx.fence, ctx.beat = lock.lost, lock.fence, beat
        return ctx

    def _escalate_failure(
        self, run: dict[str, Any], lock: IncidentLock, beat: Callable[[], None], exc: Exception
    ) -> IncidentState:
        """A node failed on something that waiting does not cure: hand the incident to a human."""
        state, seq, _ = self._stored_state(run["id"])
        node = state.next_node
        if node in {None, END, "escalate", "communicate"}:
            raise exc
        reason = scrub(f"internal error in {node}: {type(exc).__name__}: {str(exc)[:300]}")
        return self._hand_over(state, seq, lock, beat, reason)

    def _hand_over(
        self,
        state: IncidentState,
        seq: int,
        lock: IncidentLock,
        beat: Callable[[], None],
        reason: str,
    ) -> IncidentState:
        """End the run at ``escalate``, whatever node was next."""
        note(state, str(state.next_node), reason)
        state.escalation_reason, state.next_node = reason, "escalate"
        ctx = self._locked_context(state, lock, beat)
        return self.runner.run(state, ctx, fence=lock.fence, start_seq=seq)

    def latest_run(self, incident_id: str) -> dict[str, Any] | None:
        runs = self.p.store.runs_for(incident_id)
        return runs[-1] if runs else None

    def decide_approval(
        self,
        incident_id: str,
        decision: str,
        approver: str,
        reason: str,
        *,
        approval_id: str | None = None,
        resume: bool = True,
    ) -> dict[str, Any]:
        """Decide one approval. People name the approval they looked at (``approval_id``), so a
        decision never lands on another action; without it, whatever is pending is decided."""
        if decision not in {"approve", "reject"}:
            raise ValueError("decision must be approve or reject")
        if approval_id is None:
            row = self.p.store.pending_approval(incident_id)
        else:
            row = self.p.store.get_approval(approval_id)
        if row is None or row["incident_id"] != incident_id:
            what = "no pending approval" if approval_id is None else f"no approval {approval_id}"
            raise LookupError(f"incident {incident_id} has {what}")
        incident = self.p.store.get_incident(incident_id)
        if incident and incident["status"] in TERMINAL_STATUSES:
            raise ConflictError(f"incident {incident_id} is already {incident['status']}")
        limit = self.settings.max_run_age_s
        if row["status"] == "pending" and _age_s(row["requested_at"]) > limit:
            raise ConflictError(
                f"approval {row['id']} was asked for more than {_hours(limit)} ago and can no "
                "longer be decided; the incident goes to a human"
            )
        status = "approved" if decision == "approve" else "rejected"
        row = self.p.store.decide_approval(
            row["id"],
            status,
            approver,
            reason,
            {
                "incident_id": incident_id,
                "run_id": row["run_id"],
                "actor": f"human:{approver}",
                "kind": "approval",
                "name": row["action"]["action"],
                "args": {"approval_id": row["id"], "target": row["action"].get("target")},
                "outcome": status,
                "reason": reason,
            },
        )
        out: dict[str, Any] = {"approval": row}
        if resume:
            final = self.resume(row["run_id"])
            out["status"] = final.status
        return out

    # recovery ------------------------------------------------------------------------------------

    def recover_stale_runs(
        self, older_than_s: float = STALE_AFTER_S, limit: int | None = None
    ) -> list[str]:
        """Resume runs that nobody drives (see ``Store.stale_runs``), at most ``limit``. A run whose
        worker is only slow still holds its lock and is left alone; one that fails again waits
        longer each time."""
        for incident in self.p.store.incidents_without_run(older_than_s):
            # Written by the previous version, which stopped before it created the run. Every
            # worker that sees it makes up the same id, so it gets one run and not one each.
            digest = hashlib.sha256(incident["id"].encode()).hexdigest()
            self.p.store.create_run(self._new_run(f"run-{digest[:12]}", incident["id"]))
        resumed: list[str] = []
        driven = 0
        for run in self.p.store.stale_runs(older_than_s, self.settings.max_run_age_s):
            if limit is not None and driven >= limit:
                break
            when, pause = self._retry_at.get(run["id"], (0.0, RECOVER_EVERY_S))
            if self.stop.is_set() or time.monotonic() < when:
                continue
            self.beat()
            try:
                state = self.resume(run["id"])
            except LockBusy:
                continue  # another worker has it
            except (RunInterrupted, StaleFenceError, ConflictError):
                driven += 1
                continue  # another worker took it over, or this one is shutting down
            except Exception as exc:
                if is_outage(exc):
                    raise  # nothing can be resumed now
                driven += 1
                log.warning("could not resume %s: %s", run["id"], exc)
                self._retry_at[run["id"]] = (
                    time.monotonic() + pause,
                    min(pause * 2, MAX_RECOVERY_PAUSE_S),
                )
                continue
            driven += 1
            self._retry_at.pop(run["id"], None)
            resumed.append(f"{run['id']}:{state.status}")
        return resumed

    def announce_outstanding(self, older_than_s: float = STALE_AFTER_S) -> int:
        """Publish the approval and action events that the broker has not acknowledged yet."""
        store, publisher = self.p.store, self.p.publisher
        sent = 0
        for approval in store.unannounced_approvals(older_than_s):
            if not announce_approval(store, publisher, approval):
                return sent  # the broker is still down
            sent += 1
        for action in store.unannounced_actions(older_than_s):
            if not announce_action(store, publisher, action):
                return sent
            sent += 1
        return sent

    def recover(self, older_than_s: float = STALE_AFTER_S, limit: int | None = None) -> list[str]:
        """One round of recovery; never raises, since the next round comes anyway."""
        try:
            resumed = self.recover_stale_runs(older_than_s, limit)
            self.announce_outstanding(older_than_s)
            return resumed
        except Exception as exc:  # noqa: BLE001 - usually an outage of the store
            log.warning("recovery failed, trying again later: %s", exc)
            return []

    def state_of(self, incident_id: str) -> IncidentState | None:
        run = self.latest_run(incident_id)
        if run is None:
            return None
        checkpoint = self.p.store.latest_checkpoint(run["id"])
        return IncidentState.model_validate(checkpoint.state) if checkpoint else None

    @staticmethod
    def is_terminal(status: str) -> bool:
        return status in TERMINAL_STATUSES
