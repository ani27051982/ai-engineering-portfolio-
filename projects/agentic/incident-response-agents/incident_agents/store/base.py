# Author: Animesh Kumar Dubey

"""The store interface and its in-memory implementation.

``MemoryStore`` keeps everything in dictionaries behind one lock and can snapshot itself to a JSON
file, which is how the CLI keeps runs between commands without a database. ``PgStore`` (in
postgres.py) has the same methods with PostgreSQL as the system of record. Both check fencing
tokens on every checkpoint write, so a worker that lost its lock cannot overwrite a run.
"""

from __future__ import annotations

import json
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from ..engine.graph import Checkpoint
from ..models import TERMINAL_STATUSES
from ..policy.audit import GENESIS_HASH, build_entry


class StaleFenceError(RuntimeError):
    """A write carried a fencing token older than one that already wrote to the run."""


class ConflictError(RuntimeError):
    pass


class Store(Protocol):
    backend: str

    # incidents and alerts
    def create_incident(self, incident: dict[str, Any], alert: dict[str, Any]) -> None: ...
    def get_incident(self, incident_id: str) -> dict[str, Any] | None: ...
    def update_incident(self, incident_id: str, **fields: Any) -> None: ...
    def list_incidents(
        self, status: str | None = None, limit: int = 50
    ) -> list[dict[str, Any]]: ...
    def open_incidents(self, scenario: str) -> list[dict[str, Any]]: ...
    def incident_for_alert(self, alert_id: str) -> str | None: ...
    def attach_alert(self, incident_id: str, alert: dict[str, Any]) -> bool: ...
    def alerts_for(self, incident_id: str) -> list[dict[str, Any]]: ...

    # runs, checkpoints, trace
    def create_run(self, run: dict[str, Any]) -> None: ...
    def get_run(self, run_id: str) -> dict[str, Any] | None: ...
    def runs_for(self, incident_id: str) -> list[dict[str, Any]]: ...
    def stale_runs(self, older_than_s: float) -> list[dict[str, Any]]: ...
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
    def checkpoints(self, run_id: str) -> list[Checkpoint]: ...
    def steps(self, run_id: str, after_seq: int = 0) -> list[dict[str, Any]]: ...
    def record_tool_call(self, run_id: str, call: dict[str, Any]) -> None: ...
    def tool_calls(self, run_id: str) -> list[dict[str, Any]]: ...

    # approvals and actions
    def create_approval(self, approval: dict[str, Any]) -> None: ...
    def get_approval(self, approval_id: str) -> dict[str, Any] | None: ...
    def pending_approval(self, incident_id: str) -> dict[str, Any] | None: ...
    def decide_approval(
        self, approval_id: str, status: str, approver: str, reason: str
    ) -> dict[str, Any]: ...
    def action_record(self, key: str) -> dict[str, Any] | None: ...
    def record_action(self, key: str, record: dict[str, Any]) -> bool: ...

    # audit
    def append_audit(self, record: dict[str, Any]) -> dict[str, Any]: ...
    def audit_entries(self, incident_id: str | None = None) -> list[dict[str, Any]]: ...
    def audit_head(self) -> dict[str, Any]: ...

    def ping(self) -> bool: ...
    def close(self) -> None: ...


def _now() -> str:
    return datetime.now(UTC).isoformat()


class MemoryStore:
    backend = "memory"

    def __init__(self, path: Path | None = None) -> None:
        self.path = path
        self._lock = threading.RLock()
        self.incidents: dict[str, dict[str, Any]] = {}
        self.alerts: dict[str, dict[str, Any]] = {}
        self.runs: dict[str, dict[str, Any]] = {}
        self._checkpoints: dict[str, list[dict[str, Any]]] = {}
        self._steps: dict[str, list[dict[str, Any]]] = {}
        self._tool_calls: dict[str, list[dict[str, Any]]] = {}
        self.approvals: dict[str, dict[str, Any]] = {}
        self.actions: dict[str, dict[str, Any]] = {}
        self.audit: list[dict[str, Any]] = []
        if path and path.exists():
            self._load(path)

    # persistence of the snapshot (CLI) ------------------------------------------------------

    _FIELDS = (
        "incidents",
        "alerts",
        "runs",
        "_checkpoints",
        "_steps",
        "_tool_calls",
        "approvals",
        "actions",
        "audit",
    )

    def _load(self, path: Path) -> None:
        data = json.loads(path.read_text(encoding="utf-8"))
        for name in self._FIELDS:
            setattr(self, name, data.get(name.lstrip("_"), getattr(self, name)))

    def save(self) -> None:
        if not self.path:
            return
        with self._lock:
            data = {name.lstrip("_"): getattr(self, name) for name in self._FIELDS}
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, default=str), encoding="utf-8")
        tmp.replace(self.path)

    # incidents --------------------------------------------------------------------------------

    def create_incident(self, incident: dict[str, Any], alert: dict[str, Any]) -> None:
        with self._lock:
            if incident["id"] in self.incidents:
                raise ConflictError(f"incident {incident['id']} exists")
            row = {
                "duplicate_of": None,
                "hypothesis": None,
                "severity": None,
                "closed_at": None,
                "created_at": _now(),
                "updated_at": _now(),
                **incident,
                "alert": alert,
            }
            self.incidents[incident["id"]] = row
            self.alerts[alert["alert_id"]] = {
                "incident_id": incident["id"],
                "alert": alert,
                "received_at": _now(),
            }

    def get_incident(self, incident_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.incidents.get(incident_id)
            return dict(row) if row else None

    def update_incident(self, incident_id: str, **fields: Any) -> None:
        with self._lock:
            row = self.incidents[incident_id]
            row.update(fields, updated_at=_now())
            if fields.get("status") in TERMINAL_STATUSES and not row.get("closed_at"):
                row["closed_at"] = _now()

    def list_incidents(self, status: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        with self._lock:
            rows = [
                dict(r) for r in self.incidents.values() if status is None or r["status"] == status
            ]
        rows.sort(key=lambda r: r["created_at"], reverse=True)
        return rows[:limit]

    def open_incidents(self, scenario: str) -> list[dict[str, Any]]:
        with self._lock:
            return [
                dict(r)
                for r in self.incidents.values()
                if r["scenario"] == scenario and r["status"] in {"running", "awaiting_approval"}
            ]

    def incident_for_alert(self, alert_id: str) -> str | None:
        with self._lock:
            row = self.alerts.get(alert_id)
            return row["incident_id"] if row else None

    def attach_alert(self, incident_id: str, alert: dict[str, Any]) -> bool:
        with self._lock:
            if alert["alert_id"] in self.alerts:
                return False
            self.alerts[alert["alert_id"]] = {
                "incident_id": incident_id,
                "alert": alert,
                "received_at": _now(),
            }
            return True

    def alerts_for(self, incident_id: str) -> list[dict[str, Any]]:
        with self._lock:
            return [a["alert"] for a in self.alerts.values() if a["incident_id"] == incident_id]

    # runs -------------------------------------------------------------------------------------

    def create_run(self, run: dict[str, Any]) -> None:
        with self._lock:
            self.runs[run["id"]] = {
                "fence": 0,
                "last_seq": 0,
                "next_node": None,
                "started_at": _now(),
                "updated_at": _now(),
                "finished_at": None,
                **run,
            }
            self._checkpoints[run["id"]] = []
            self._steps[run["id"]] = []
            self._tool_calls[run["id"]] = []

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.runs.get(run_id)
            return dict(row) if row else None

    def runs_for(self, incident_id: str) -> list[dict[str, Any]]:
        with self._lock:
            return sorted(
                (dict(r) for r in self.runs.values() if r["incident_id"] == incident_id),
                key=lambda r: r["started_at"],
            )

    def stale_runs(self, older_than_s: float) -> list[dict[str, Any]]:
        cutoff = datetime.now(UTC).timestamp() - older_than_s
        with self._lock:
            return [
                dict(r)
                for r in self.runs.values()
                if r["status"] == "running"
                and datetime.fromisoformat(r["updated_at"]).timestamp() < cutoff
            ]

    def save_checkpoint(
        self,
        run_id: str,
        seq: int,
        node: str,
        state: dict[str, Any],
        next_node: str | None,
        fence: int | None,
        step: dict[str, Any],
    ) -> None:
        with self._lock:
            run = self.runs[run_id]
            if fence is not None:
                if fence < run["fence"]:
                    raise StaleFenceError(
                        f"run {run_id}: fencing token {fence} is older than {run['fence']}"
                    )
                run["fence"] = fence
            if any(c["seq"] == seq for c in self._checkpoints[run_id]):
                raise ConflictError(f"run {run_id} already has checkpoint {seq}")
            self._checkpoints[run_id].append(
                {
                    "seq": seq,
                    "node": node,
                    "next_node": next_node,
                    "state": json.loads(json.dumps(state)),
                    "created_at": datetime.now(UTC).timestamp(),
                }
            )
            self._steps[run_id].append(
                {
                    "run_id": run_id,
                    "seq": seq,
                    "created_at": _now(),
                    **step,
                    "detail": _step_detail(state, node),
                }
            )
            status = state["status"]
            run.update(status=status, last_seq=seq, next_node=next_node, updated_at=_now())
            if status in TERMINAL_STATUSES and not run.get("finished_at"):
                run["finished_at"] = _now()
            self.update_incident(state["incident_id"], **_incident_fields(state))
        self.save()  # no-op without a snapshot file; with one, a crash loses no checkpoint

    def latest_checkpoint(self, run_id: str) -> Checkpoint | None:
        with self._lock:
            rows = self._checkpoints.get(run_id) or []
            if not rows:
                return None
            c = rows[-1]
            return Checkpoint(
                run_id,
                c["seq"],
                c["node"],
                c["next_node"],
                json.loads(json.dumps(c["state"])),
                c["created_at"],
            )

    def checkpoints(self, run_id: str) -> list[Checkpoint]:
        with self._lock:
            return [
                Checkpoint(run_id, c["seq"], c["node"], c["next_node"], c["state"], c["created_at"])
                for c in self._checkpoints.get(run_id, [])
            ]

    def steps(self, run_id: str, after_seq: int = 0) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(s) for s in self._steps.get(run_id, []) if s["seq"] > after_seq]

    def record_tool_call(self, run_id: str, call: dict[str, Any]) -> None:
        with self._lock:
            calls = self._tool_calls.setdefault(run_id, [])
            calls.append({"id": len(calls) + 1, "run_id": run_id, "created_at": _now(), **call})

    def tool_calls(self, run_id: str) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(c) for c in self._tool_calls.get(run_id, [])]

    # approvals and actions ----------------------------------------------------------------------

    def create_approval(self, approval: dict[str, Any]) -> None:
        with self._lock:
            if self.pending_approval(approval["incident_id"]):
                raise ConflictError(f"incident {approval['incident_id']} has a pending approval")
            self.approvals[approval["id"]] = {
                "status": "pending",
                "approver": None,
                "reason": None,
                "requested_at": _now(),
                "decided_at": None,
                **approval,
            }

    def get_approval(self, approval_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.approvals.get(approval_id)
            return dict(row) if row else None

    def pending_approval(self, incident_id: str) -> dict[str, Any] | None:
        with self._lock:
            for row in self.approvals.values():
                if row["incident_id"] == incident_id and row["status"] == "pending":
                    return dict(row)
            return None

    def decide_approval(
        self, approval_id: str, status: str, approver: str, reason: str
    ) -> dict[str, Any]:
        with self._lock:
            row = self.approvals.get(approval_id)
            if row is None:
                raise KeyError(approval_id)
            if row["status"] != "pending":
                raise ConflictError(f"approval {approval_id} is already {row['status']}")
            row.update(status=status, approver=approver, reason=reason, decided_at=_now())
            return dict(row)

    def action_record(self, key: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.actions.get(key)
            return dict(row) if row else None

    def record_action(self, key: str, record: dict[str, Any]) -> bool:
        with self._lock:
            if key in self.actions:
                return False
            self.actions[key] = {"executed_at": _now(), **record}
            return True

    # audit --------------------------------------------------------------------------------------

    def append_audit(self, record: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            prev = self.audit[-1]["hash"] if self.audit else GENESIS_HASH
            entry = build_entry(record, len(self.audit) + 1, prev, datetime.now(UTC))
            self.audit.append(entry)
            return dict(entry)

    def audit_entries(self, incident_id: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            return [
                dict(e)
                for e in self.audit
                if incident_id is None or e["incident_id"] == incident_id
            ]

    def audit_head(self) -> dict[str, Any]:
        with self._lock:
            return {
                "seq": len(self.audit),
                "hash": self.audit[-1]["hash"] if self.audit else GENESIS_HASH,
            }

    def ping(self) -> bool:
        return True

    def close(self) -> None:
        self.save()


def _step_detail(state: dict[str, Any], node: str) -> dict[str, Any]:
    """What the trace shows for a step: a compact view of what the node changed."""
    detail: dict[str, Any] = {
        "sim_clock": state["sim"]["clock"],
        "tool_calls": state["budget"]["tool_calls"],
        "tokens": state["budget"]["tokens_in"] + state["budget"]["tokens_out"],
    }
    if state["timeline"]:
        detail["timeline"] = state["timeline"][-1]["text"]
    if node in {"investigate", "verify"} and state.get("hypothesis"):
        h = state["hypothesis"]
        detail["hypothesis"] = f"{h['fault_type']} on {h['service']} ({h['confidence']:.2f})"
    if node in {"remediate", "execute", "await_approval"} and state.get("proposal"):
        p = state["proposal"]
        detail["proposal"] = f"{p['action']} {p.get('target') or ''}".strip()
    if state.get("policy"):
        detail["policy"] = state["policy"]["verdict"]
    return detail


def _incident_fields(state: dict[str, Any]) -> dict[str, Any]:
    fields: dict[str, Any] = {"status": state["status"]}
    if state.get("severity"):
        fields["severity"] = state["severity"]
    if state.get("hypothesis"):
        fields["hypothesis"] = state["hypothesis"]
    if state.get("duplicate_of"):
        fields["duplicate_of"] = state["duplicate_of"]
    return fields
