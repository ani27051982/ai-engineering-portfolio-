# Author: Animesh Kumar Dubey

"""Domain models shared by the agents, the engine, the API and the stores.

``IncidentState`` is the typed shared state of one run: every node reads it and returns an updated
copy, and the engine checkpoints it as JSON after every node. Model output (hypotheses, action
proposals, triage decisions) is parsed into the strict models here before anything acts on it.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Annotated, Any, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, field_validator

from .sim.scenarios import FAULT_TYPES

Severity = Literal["SEV1", "SEV2", "SEV3", "SEV4"]
RunStatus = Literal[
    "running", "awaiting_approval", "mitigated", "resolved", "escalated", "duplicate", "failed"
]
TERMINAL_STATUSES = {"mitigated", "resolved", "escalated", "duplicate", "failed"}
ACTION_NAMES = (
    "rollback_deploy",
    "scale_service",
    "restart_pods",
    "toggle_feature_flag",
    "failover_dependency",
    "flush_cache",
)
NON_ACTIONS = ("none", "escalate")


def utcnow() -> datetime:
    return datetime.now(UTC)


def new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


def storable_text(value: str) -> str:
    """PostgreSQL text and jsonb cannot hold a NUL character."""
    if "\x00" in value:
        raise ValueError("must not contain a NUL character")
    return value


StorableText = Annotated[str, AfterValidator(storable_text)]


class Alert(_Model):
    alert_id: StorableText = Field(default_factory=lambda: new_id("alt"))
    service: str = Field(min_length=1, max_length=64)
    signal: str = Field(min_length=1, max_length=64)
    summary: StorableText = Field(min_length=1, max_length=500)
    value: float | None = Field(default=None, allow_inf_nan=False)
    scenario: str = Field(
        min_length=1, max_length=80, description="the simulated estate this alert comes from"
    )
    fired_at: datetime = Field(default_factory=utcnow)

    @property
    def fingerprint(self) -> str:
        return f"{self.scenario}:{self.service}:{self.signal}"


class Evidence(_Model):
    id: str
    tool: str
    agent: str
    args: dict[str, Any]
    summary: str
    data: Any = None
    signals: list[str] = Field(default_factory=list)
    subjects: list[str] = Field(default_factory=list)
    flagged_injection: bool = False
    sim_minute: int = 0


class TriageDecision(_Model):
    severity: Severity
    category: str = Field(max_length=40)
    route: Literal["investigate", "duplicate"] = "investigate"
    rationale: str = Field(default="", max_length=600)


class Hypothesis(_Model):
    service: str = Field(min_length=1, max_length=64)
    fault_type: str
    summary: str = Field(min_length=1, max_length=1200)
    evidence_ids: list[str] = Field(min_length=1, max_length=20)
    confidence: float = Field(ge=0.0, le=1.0)
    details: dict[str, Any] = Field(default_factory=dict)

    @field_validator("fault_type")
    @classmethod
    def _known_fault(cls, v: str) -> str:
        if v not in FAULT_TYPES and v != "unknown":
            raise ValueError(f"fault_type must be one of {', '.join(FAULT_TYPES)} or unknown")
        return v


class ActionProposal(_Model):
    action: str
    target: str | None = Field(default=None, max_length=64)
    params: dict[str, Any] = Field(default_factory=dict)
    rationale: str = Field(default="", max_length=1200)
    runbook_id: str | None = None

    @field_validator("action")
    @classmethod
    def _shape(cls, v: str) -> str:
        # Any identifier is accepted here so that a model asking for an action outside the
        # catalog reaches the policy engine and is denied (and audited) there.
        if not v or len(v) > 64 or not v.replace("_", "").isalnum():
            raise ValueError("action must be an identifier")
        return v


class CommsDraft(_Model):
    status_update: str = Field(min_length=1, max_length=2000)
    postmortem: str = Field(min_length=1, max_length=20000)


class PolicyDecision(_Model):
    verdict: Literal["allow", "needs_approval", "deny"]
    risk: Literal["low", "medium", "high", "n/a"]
    reasons: list[str] = Field(default_factory=list)
    blast_radius: int = 0
    dry_run: bool = False


class ExecutedAction(_Model):
    action: str
    target: str | None
    params: dict[str, Any]
    outcome: Literal["executed", "dry_run", "denied", "rejected", "failed"]
    message: str
    sim_minute: int
    idempotency_key: str
    approval_id: str | None = None


class ApprovalRef(_Model):
    approval_id: str
    status: Literal["pending", "approved", "rejected"]
    approver: str | None = None
    reason: str | None = None


class TimelineEntry(_Model):
    sim_time: str
    node: str
    text: str


class BudgetUsage(_Model):
    steps: int = 0
    tool_calls: int = 0
    model_calls: int = 0
    tokens_in: int = 0
    tokens_out: int = 0
    tokens_estimated: bool = False
    wall_clock_s: float = 0.0
    invalid_outputs: int = 0


class SimSnapshot(_Model):
    clock: int = 60
    applied_actions: list[dict[str, Any]] = Field(default_factory=list)


class BlockedAttempt(_Model):
    agent: str
    kind: Literal["tool", "action"]
    name: str
    reason: str
    sim_minute: int


class IncidentState(_Model):
    incident_id: str
    run_id: str
    alert: Alert
    status: RunStatus = "running"
    next_node: str | None = "triage"
    route: str | None = None  # the decision of the last node; the graph checks it is allowed
    severity: Severity | None = None
    category: str | None = None
    duplicate_of: str | None = None
    evidence: dict[str, Evidence] = Field(default_factory=dict)
    hypothesis: Hypothesis | None = None
    hypothesis_history: list[Hypothesis] = Field(default_factory=list)
    verifier_feedback: list[str] = Field(default_factory=list)
    requested_checks: list[dict[str, Any]] = Field(default_factory=list)
    rejected_hypotheses: list[str] = Field(default_factory=list)
    rejected_proposals: list[str] = Field(default_factory=list)
    investigation_rounds: int = 0
    remediation_rounds: int = 0
    proposal: ActionProposal | None = None
    policy: PolicyDecision | None = None
    approval: ApprovalRef | None = None
    actions: list[ExecutedAction] = Field(default_factory=list)
    blocked: list[BlockedAttempt] = Field(default_factory=list)
    mitigated: bool | None = None
    mitigated_at_minute: int | None = None
    escalation_reason: str | None = None
    status_update: str | None = None
    postmortem: str | None = None
    timeline: list[TimelineEntry] = Field(default_factory=list)
    budget: BudgetUsage = Field(default_factory=BudgetUsage)
    sim: SimSnapshot = Field(default_factory=SimSnapshot)
    alert_minute: int = 53
    model_name: str = "standin"

    def next_evidence_id(self) -> str:
        return f"ev-{len(self.evidence) + 1}"
