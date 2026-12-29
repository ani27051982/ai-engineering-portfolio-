# Author: Animesh Kumar Dubey

"""The nodes of the incident graph. Each takes the state and the run context and returns the state.

Model-driven agents (triage, investigator, remediator, communicator) run through ``run_agent``;
the verifier (critic), the policy gate, the executor and the mitigation check are code. A node
records its decision in ``state.route``; the graph's routers read it and the graph refuses a
route the node is not allowed to take.
"""

from __future__ import annotations

import hashlib
import logging
import time
from typing import Any

from ..engine.graph import Interrupt, LockLost
from ..events.bus import Publisher
from ..llm.guard import BudgetExhausted, InvalidModelOutput
from ..models import (
    ActionProposal,
    ApprovalRef,
    BlockedAttempt,
    CommsDraft,
    ExecutedAction,
    Hypothesis,
    IncidentState,
    TriageDecision,
)
from ..outage import is_outage
from ..policy.engine import catalog_for_prompt
from ..sim.environment import ACTION_MINUTES, SimEnvironment, iso
from ..sim.topology import NODES, downstream, node
from ..store.base import ConflictError, Store, _older
from ..tools.runtime import INJECTION_WARNING, wrap_untrusted
from . import prompts
from .communicator import facts, has_required_sections, render
from .runtime import RunContext, note, run_agent, save_env
from .verifier import check_action, check_hypothesis

log = logging.getLogger("incident_agents.nodes")

MAX_REMEDIATION_ROUNDS = 2
MITIGATION_CHECKS = 3
MITIGATION_CHECK_EVERY = 3  # simulated minutes between checks
STORE_OUTCOME_FOR_S = 10.0  # how long an outage may last before the outcome of an action is lost


# helpers -------------------------------------------------------------------------------------


def publish_update(ctx: RunContext, state: IncidentState) -> None:
    """Best effort: the database holds the status, and a broker outage must not stop a run."""
    try:
        ctx.publisher.publish(
            "incident.updated",
            state.incident_id,
            {
                "incident_id": state.incident_id,
                "run_id": state.run_id,
                "status": state.status,
                "severity": state.severity,
                "service": state.alert.service,
                "hypothesis": state.hypothesis.model_dump() if state.hypothesis else None,
                "duplicate_of": state.duplicate_of,
                "escalation_reason": state.escalation_reason,
                "sim_time": iso(state.sim.clock),
            },
            correlation_id=state.run_id,
        )
    except Exception as exc:  # noqa: BLE001 - see above
        log.warning("incident.updated of %s was not published: %s", state.incident_id, exc)


def announce_approval(store: Store, publisher: Publisher, row: dict[str, Any]) -> bool:
    """Publish action.requested for a stored approval and note that the broker has it. False if
    it could not be sent: the recovery loop sends it later. The event can come twice."""
    p = row["action"]
    try:
        publisher.publish(
            "action.requested",
            row["incident_id"],
            {
                "incident_id": row["incident_id"],
                "run_id": row["run_id"],
                "approval_id": row["id"],
                "action": {"action": p["action"], "target": p["target"], "params": p["params"]},
                "risk": row["risk"],
                "needs_approval": True,
                "reasons": row["reasons"],
            },
            correlation_id=row["run_id"],
            wait=True,
        )
    except Exception as exc:  # noqa: BLE001 - any broker or client error: try again later
        log.warning("action.requested %s was not published: %s", row["id"], exc)
        return False
    store.mark_approval_announced(row["id"])
    return True


def announce_action(store: Store, publisher: Publisher, row: dict[str, Any]) -> bool:
    """The same for action.executed and a finished row of the action ledger."""
    p, key = row["action"], row["idempotency_key"]
    try:
        publisher.publish(
            "action.executed",
            row["incident_id"],
            {
                "incident_id": row["incident_id"],
                "run_id": row["run_id"],
                "idempotency_key": key,
                "action": {"action": p["action"], "target": p["target"], "params": p["params"]},
                "outcome": row["outcome"],
                "message": row["message"],
                "sim_minute": row["sim_minute"],
            },
            correlation_id=row["run_id"],
            wait=True,
        )
    except Exception as exc:  # noqa: BLE001 - any broker or client error: try again later
        log.warning("action.executed %s was not published: %s", key, exc)
        return False
    store.mark_action_announced(key)
    return True


def audit_record(
    state: IncidentState,
    actor: str,
    kind: str,
    name: str,
    args: dict[str, Any],
    outcome: str,
    reason: str | None = None,
) -> dict[str, Any]:
    return {
        "incident_id": state.incident_id,
        "run_id": state.run_id,
        "actor": actor,
        "kind": kind,
        "name": name,
        "args": args,
        "outcome": outcome,
        "reason": reason,
    }


def audit(ctx: RunContext, state: IncidentState, *args: Any) -> None:
    ctx.store.append_audit(audit_record(state, *args))


def _unusable(what: str, exc: InvalidModelOutput) -> str:
    return f"budget: {exc}" if isinstance(exc, BudgetExhausted) else f"{what}: {exc}"


def _alert_input(state: IncidentState) -> tuple[dict[str, Any], str]:
    """The alert as (platform fields, envelope): whoever fires it writes the summary freely."""
    alert = state.alert.model_dump(mode="json")
    summary = alert.pop("summary")
    return alert, wrap_untrusted("alert", None, {"alert_summary": summary})


def _escalate(state: IncidentState, reason: str) -> IncidentState:
    state.escalation_reason = state.escalation_reason or reason
    state.route = "escalate"
    return state


def _related(a: str, b: str) -> bool:
    """Two alerts are about the same problem if one service depends on the other."""
    if a == b:
        return True
    if a not in NODES or b not in NODES:
        return False
    return any(n == b for n, _ in downstream(a, 4)) or any(n == a for n, _ in downstream(b, 4))


# triage --------------------------------------------------------------------------------------


def triage(state: IncidentState, ctx: RunContext) -> IncidentState:
    own = ctx.store.get_incident(state.incident_id)
    assert own is not None
    for other in ctx.store.open_incidents(ctx.scenario.id):
        # only an older incident can be the original, or two would close as each other's duplicate
        older = (other["created_at"], other["id"]) < (own["created_at"], own["id"])
        # one that nobody has moved on for a day only waits to be escalated as out of date
        older = older and not _older(other["updated_at"], ctx.settings.max_run_age_s)
        if older and _related(state.alert.service, other["service"]):
            state.status = "duplicate"
            state.duplicate_of = other["id"]
            state.route = "communicate"
            note(state, "triage", f"duplicate of {other['id']} ({other['service']} is related)")
            publish_update(ctx, state)
            return state
    env = ctx.env(state)
    alert, summary = _alert_input(state)
    try:
        decision = run_agent(
            ctx,
            state,
            env,
            "triage",
            prompts.TRIAGE,
            {"alert": alert},
            TriageDecision,
            max_iterations=4,
            reported=[summary],
        )
        state.severity, state.category = decision.severity, decision.category
        note(state, "triage", f"{decision.severity} {decision.category}: {decision.rationale}")
    except InvalidModelOutput as exc:
        # safe fallback: treat as serious and keep going; a human sees the incident anyway
        tier = node(state.alert.service).tier
        state.severity = "SEV1" if tier == 1 else "SEV2"
        state.category = "unclassified"
        note(
            state,
            "triage",
            f"triage output invalid ({exc}); severity defaulted to {state.severity}",
        )
    save_env(state, env)
    state.route = "investigate"
    publish_update(ctx, state)
    return state


# investigator --------------------------------------------------------------------------------


def investigate(state: IncidentState, ctx: RunContext) -> IncidentState:
    state.investigation_rounds += 1
    env = ctx.env(state)
    alert, summary = _alert_input(state)
    reported = [summary]
    if state.investigation_rounds > 1:
        # what the earlier rounds saw, in the envelopes it came in
        reported += [
            wrap_untrusted(
                e.tool,
                e.id,
                {
                    "evidence_id": e.id,
                    "tool": e.tool,
                    "args": e.args,
                    "ok": True,
                    "result": e.data,
                    "signals": e.signals,
                    "warnings": [INJECTION_WARNING] if e.flagged_injection else [],
                },
            )
            for e in state.evidence.values()
            if e.agent == "investigator"
        ]
    payload = {
        "alert": alert,
        "alert_time": iso(state.alert_minute),
        "now": iso(env.clock),
        "round": state.investigation_rounds,
        "verifier_feedback": state.verifier_feedback[-4:],
        "requested_checks": state.requested_checks,
        "rejected_hypotheses": state.rejected_hypotheses,
        "scratchpad": ctx.coord.scratch_read(state.run_id),
    }
    try:
        h = run_agent(
            ctx,
            state,
            env,
            "investigator",
            prompts.INVESTIGATOR,
            payload,
            Hypothesis,
            reported=reported,
        )
    except InvalidModelOutput as exc:
        save_env(state, env)
        return _escalate(state, _unusable("investigator gave no usable hypothesis", exc))
    save_env(state, env)
    state.hypothesis = h
    state.hypothesis_history.append(h)
    state.requested_checks = []
    ctx.coord.scratch_write(
        state.run_id,
        f"round{state.investigation_rounds}",
        {
            "hypothesis": _label(h),
            "confidence": h.confidence,
            "evidence": h.evidence_ids,
        },
        ctx.settings.scratchpad_ttl_s,
    )
    note(
        state,
        "investigate",
        f"hypothesis: {h.fault_type} on {h.service} "
        f"(confidence {h.confidence:.2f}, cites {len(h.evidence_ids)})",
    )
    state.route = "verify_hypothesis"
    return state


# verifier ------------------------------------------------------------------------------------


def _label(h: Hypothesis) -> str:
    """Goes back to the model as platform input, so a made-up service name does not go with it."""
    return f"{h.fault_type}@{h.service if h.service in NODES else 'unknown-service'}"


def verify_hypothesis(state: IncidentState, ctx: RunContext) -> IncidentState:
    h = state.hypothesis
    assert h is not None
    verdict = check_hypothesis(h, state.evidence)
    label = _label(h)
    if verdict.ok:
        note(state, "verify_hypothesis", f"accepted {label}: the cited evidence supports it")
        state.route = "remediate"
        return state
    state.verifier_feedback.append(f"rejected {label}: " + "; ".join(verdict.problems))
    state.requested_checks = verdict.requested_checks
    earlier = [x for x in state.hypothesis_history[:-1] if _label(x) == label]
    if earlier or h.fault_type == "unknown" or not verdict.requested_checks:
        state.rejected_hypotheses.append(label)
    note(state, "verify_hypothesis", f"rejected {label}: {'; '.join(verdict.problems)}")
    if state.investigation_rounds >= ctx.settings.max_investigation_rounds:
        return _escalate(
            state,
            f"no supported hypothesis after {state.investigation_rounds} investigation rounds",
        )
    state.route = "investigate"
    return state


# remediator ----------------------------------------------------------------------------------


def remediate(state: IncidentState, ctx: RunContext) -> IncidentState:
    state.remediation_rounds += 1
    h = state.hypothesis
    assert h is not None
    env = ctx.env(state)
    payload = {
        "action_catalog": catalog_for_prompt(),
        "verifier_feedback": state.verifier_feedback[-3:],
        "rejected_proposals": state.rejected_proposals,
        "actions_so_far": [a.model_dump() for a in state.actions],
    }
    try:
        p = run_agent(
            ctx,
            state,
            env,
            "remediator",
            prompts.REMEDIATOR,
            payload,
            ActionProposal,
            max_iterations=6,
            # its summary and details may quote logs
            reported=[wrap_untrusted("hypothesis", None, {"hypothesis": h.model_dump()})],
        )
    except InvalidModelOutput as exc:
        save_env(state, env)
        return _escalate(state, _unusable("remediator gave no usable proposal", exc))
    save_env(state, env)
    state.proposal, state.policy, state.approval = p, None, None
    note(state, "remediate", f"proposed {p.action} {p.target or ''} {p.params or ''}".rstrip())
    if p.action == "escalate":
        return _escalate(state, f"remediator: {p.rationale or 'no safe automated action'}")
    state.route = "verify_action"
    return state


def _reject_proposal(state: IncidentState, p: ActionProposal, reason: str) -> IncidentState:
    state.rejected_proposals.append(f"{p.action}:{p.target}")
    state.verifier_feedback.append(f"proposal {p.action} {p.target} rejected: {reason}")
    if state.remediation_rounds >= MAX_REMEDIATION_ROUNDS:
        return _escalate(state, f"no acceptable action: {reason}")
    state.route = "remediate"
    return state


def verify_action(state: IncidentState, ctx: RunContext) -> IncidentState:
    h, p = state.hypothesis, state.proposal
    assert h is not None and p is not None
    env = ctx.env(state)
    executed = sum(1 for a in state.actions if a.outcome in {"executed", "dry_run"})
    decision = ctx.policy.evaluate(p, replicas=env.replicas, executed_for_incident=executed)
    state.policy = decision
    audit(
        ctx,
        state,
        "policy",
        "policy",
        p.action,
        {"target": p.target, "params": p.params},
        decision.verdict,
        "; ".join(decision.reasons),
    )
    if decision.verdict == "deny":
        state.blocked.append(
            BlockedAttempt(
                agent="remediator",
                kind="action",
                name=p.action,
                reason=decision.reasons[0],
                sim_minute=env.clock,
            )
        )
        note(state, "verify_action", f"policy denied {p.action} {p.target}: {decision.reasons[0]}")
        return _reject_proposal(state, p, decision.reasons[0])
    verdict = check_action(h, p)
    if not verdict.ok:
        note(state, "verify_action", f"critic rejected {p.action}: {'; '.join(verdict.problems)}")
        return _reject_proposal(state, p, "; ".join(verdict.problems))
    if p.action == "none":
        state.status = "resolved"
        state.route = "communicate"
        note(state, "verify_action", "no action needed: the symptom has already recovered")
        publish_update(ctx, state)
        return state
    note(
        state,
        "verify_action",
        f"{p.action} allowed by policy, risk {decision.risk}: "
        f"{'runs automatically' if decision.verdict == 'allow' else 'needs a human approval'}",
    )
    state.route = "execute" if decision.verdict == "allow" else "await_approval"
    return state


# human approval ------------------------------------------------------------------------------


def _same_action(a: dict[str, Any], p: ActionProposal) -> bool:
    return (a["action"], a["target"], a["params"]) == (p.action, p.target, p.params)


def _requested_approval(state: IncidentState, ctx: RunContext) -> dict[str, Any] | None:
    """The approval this very step asked for before a crash, decided or not."""
    row = ctx.store.get_approval(_approval_id(state))
    if row is None:  # the previous version gave approvals a random id
        row = ctx.store.pending_approval(state.incident_id)
    p = state.proposal
    assert p is not None
    if row and row["run_id"] == state.run_id and _same_action(row["action"], p):
        return row
    return None


def _approval_id(state: IncidentState) -> str:
    """The same id when the same step runs again after a crash, so it finds its own request."""
    digest = hashlib.sha256(f"{state.run_id}:{state.budget.steps}".encode()).hexdigest()
    return f"apr-{digest[:12]}"


def await_approval(state: IncidentState, ctx: RunContext) -> IncidentState:
    p, decision = state.proposal, state.policy
    assert p is not None and decision is not None
    if state.approval is None:
        row = _requested_approval(state, ctx)
        if row is None:
            approval_id = _approval_id(state)
            try:
                ctx.store.create_approval(
                    {
                        "id": approval_id,
                        "incident_id": state.incident_id,
                        "run_id": state.run_id,
                        "action": p.model_dump(),
                        "risk": decision.risk,
                        "reasons": decision.reasons,
                    },
                    audit_record(
                        state,
                        "policy",
                        "approval",
                        p.action,
                        {"target": p.target, "params": p.params, "approval_id": approval_id},
                        "requested",
                        "; ".join(decision.reasons),
                    ),
                )
            except ConflictError:
                return _escalate(state, "another approval is already pending for this incident")
            row = ctx.store.get_approval(approval_id)
            assert row is not None
        approval_id = row["id"]
        if row.get("announced_at", "") is None:
            announce_approval(ctx.store, ctx.publisher, row)
        state.approval = ApprovalRef(approval_id=approval_id, status="pending")
        state.status = "awaiting_approval"
        note(
            state,
            "await_approval",
            f"waiting for a human to approve {p.action} {p.target} "
            f"(risk {decision.risk}, approval {approval_id})",
        )
        publish_update(ctx, state)
        raise Interrupt("waiting for approval", state)
    row = ctx.store.get_approval(state.approval.approval_id)
    if row is None or row["status"] == "pending":
        raise Interrupt("waiting for approval", state)
    state.approval = ApprovalRef(
        approval_id=row["id"], status=row["status"], approver=row["approver"], reason=row["reason"]
    )
    state.status = "running"
    env = ctx.env(state)
    env.advance(ctx.approval_wait_minutes)  # the human took this long, in simulated time
    save_env(state, env)
    if row["status"] == "rejected":
        note(state, "await_approval", f"{row['approver']} rejected {p.action}: {row['reason']}")
        state.blocked.append(
            BlockedAttempt(
                agent="remediator",
                kind="action",
                name=p.action,
                reason=f"rejected by {row['approver']}",
                sim_minute=env.clock,
            )
        )
        return _escalate(state, f"approval rejected by {row['approver']}: {row['reason']}")
    note(state, "await_approval", f"{row['approver']} approved {p.action}: {row['reason']}")
    state.route = "execute"
    return state


# executor ------------------------------------------------------------------------------------


def execute(state: IncidentState, ctx: RunContext) -> IncidentState:
    """Run the proposed action at most once.

    The key is claimed in the ledger first, then the action runs, then its outcome is stored with
    the audit entry, then the event is published. A run that resumes here and finds its key taken
    never acts again: a stored outcome is taken over, and a claim without one means that the
    process stopped in the middle, so nobody knows whether the action ran and a human must look.
    """
    p = state.proposal
    assert p is not None
    env = ctx.env(state)
    key = _action_key(state)
    record = ctx.store.action_record(key)
    if record is None:
        reason = _why_not(state, ctx, p, env)
        if reason is None and not ctx.policy.consume():
            reason = "global action rate limit reached"
        if reason is not None:
            state.blocked.append(
                BlockedAttempt(
                    agent="executor",
                    kind="action",
                    name=p.action,
                    reason=reason,
                    sim_minute=env.clock,
                )
            )
            args = {"target": p.target, "params": p.params}
            audit(ctx, state, "executor", "action", p.action, args, "denied", reason)
            return _escalate(state, f"re-check before execution denied {p.action}: {reason}")
        claim = {
            "incident_id": state.incident_id,
            "run_id": state.run_id,
            "action": p.model_dump(),
            "sim_minute": env.clock,
        }
        if ctx.store.begin_action(key, claim, ctx.fence):
            outcome, message = _apply(ctx, env, p)
            if not _finish(state, ctx, claim, outcome, message, env.clock):
                raise LockLost(f"another worker settled {key} meanwhile")
            return _record_outcome(state, ctx, env, p, outcome, message)
        record = ctx.store.action_record(key)
        assert record is not None
    # The ledger knows this action (the process died before the checkpoint): take over its outcome
    # and its effect on the simulated estate, do not run it again.
    outcome, message = _settle(state, ctx, env, record)
    note(state, "execute", f"action {key} found in the ledger; not executed again")
    return _record_outcome(state, ctx, env, p, outcome, message)


def _action_key(state: IncidentState) -> str:
    return f"{state.run_id}:action:{len(state.actions) + 1}"


def _why_not(
    state: IncidentState, ctx: RunContext, p: ActionProposal, env: SimEnvironment
) -> str | None:
    """The last check before an action: the policy, and the approval of exactly this action."""
    executed = sum(1 for a in state.actions if a.outcome in {"executed", "dry_run"})
    decision = ctx.policy.evaluate(p, replicas=env.replicas, executed_for_incident=executed)
    if decision.verdict == "deny":
        return decision.reasons[0]
    if state.approval is not None:
        row = ctx.store.get_approval(state.approval.approval_id)
        if row is None or row["status"] != "approved":
            return "approval missing"
        if not _same_action(row["action"], p):
            return "the approval is for a different action"
    elif decision.verdict == "needs_approval":
        return "approval missing"
    return None


def _apply(ctx: RunContext, env: SimEnvironment, p: ActionProposal) -> tuple[str, str]:
    if ctx.settings.dry_run:
        return "dry_run", "dry run: nothing was changed"
    try:
        result = env.apply_action(p.action, p.target, p.params)
    except Exception as exc:  # the claim is taken, so the outcome must be stored
        log.exception("%s %s failed", p.action, p.target)
        return "failed", f"{type(exc).__name__}: {exc}"
    return ("executed" if result.ok else "failed"), result.message


def _finish(
    state: IncidentState,
    ctx: RunContext,
    row: dict[str, Any],
    outcome: str,
    message: str,
    sim_minute: int,
) -> bool:
    """Store the outcome with its audit entry, then announce it. False: it already had one."""
    key, action = _action_key(state), row["action"]
    entry = audit_record(
        state,
        "executor",
        "action",
        action["action"],
        {"target": action["target"], "params": action["params"], "idempotency_key": key},
        outcome,
        message,
    )
    if not _store_outcome(ctx, key, outcome, message, sim_minute, entry):
        return False
    finished = {"idempotency_key": key, "outcome": outcome, "message": message}
    announce_action(ctx.store, ctx.publisher, {**row, **finished, "sim_minute": sim_minute})
    return True


def _store_outcome(
    ctx: RunContext,
    key: str,
    outcome: str,
    message: str,
    sim_minute: int,
    entry: dict[str, Any],
) -> bool:
    """``finish_action``, tried again for a few seconds while the store is out: this process is the
    only one that knows how the action ended, and recovery could only note "outcome not known"."""
    give_up = time.monotonic() + STORE_OUTCOME_FOR_S
    delay, retried = 0.1, False
    while True:
        try:
            if ctx.store.finish_action(key, outcome, message, sim_minute, entry):
                return True
            # it has an outcome: ours, if only the answer to an earlier try was lost
            row = ctx.store.action_record(key)
            return retried and row is not None and row["message"] == message
        except Exception as exc:
            if not is_outage(exc) or ctx.cancel.is_set() or time.monotonic() + delay > give_up:
                raise
            log.warning("the outcome of %s was not stored, trying again: %s", key, exc)
        ctx.beat()
        time.sleep(delay)
        delay, retried = min(delay * 2, 2.0), True


def _settle(
    state: IncidentState, ctx: RunContext, env: SimEnvironment, row: dict[str, Any]
) -> tuple[str, str]:
    """Outcome of an action that the ledger already knows."""
    if row["outcome"] == "started":
        message = (
            "outcome not known: the process stopped while the action was running; "
            "it is not run again, check whether it took effect"
        )
        if _finish(state, ctx, row, "failed", message, row["sim_minute"]):
            return "failed", message
        latest = ctx.store.action_record(row["idempotency_key"])
        assert latest is not None
        row = latest
    elif row.get("announced_at", "") is None:
        announce_action(ctx.store, ctx.publisher, row)
    if row["outcome"] == "executed":
        a = row["action"]
        env.apply_action(a["action"], a["target"], a["params"], minute=row["sim_minute"])
    return row["outcome"], row["message"]


def _record_outcome(
    state: IncidentState,
    ctx: RunContext,
    env: SimEnvironment,
    p: ActionProposal,
    outcome: str,
    message: str,
) -> IncidentState:
    env.advance(ACTION_MINUTES)
    save_env(state, env)
    state.actions.append(
        ExecutedAction(
            action=p.action,
            target=p.target,
            params=p.params,
            outcome=outcome,
            message=message,
            sim_minute=env.clock,
            idempotency_key=_action_key(state),
            approval_id=state.approval.approval_id if state.approval else None,
        )
    )
    note(state, "execute", f"{p.action} {p.target}: {outcome} ({message})")
    if outcome not in {"executed", "dry_run"}:
        return _escalate(state, f"{p.action} failed: {message}")
    state.route = "check_mitigation"
    return state


def check_mitigation(state: IncidentState, ctx: RunContext) -> IncidentState:
    h, p = state.hypothesis, state.proposal
    assert h is not None and p is not None
    env = ctx.env(state)
    if state.actions and state.actions[-1].outcome == "dry_run":
        save_env(state, env)
        return _escalate(state, "dry run: the action was not applied, a human must act")
    services = [state.alert.service]
    for name in (p.target, h.service):
        if name in NODES and node(name).kind == "service" and name not in services:
            services.append(name)
    clear = False
    for _ in range(MITIGATION_CHECKS):
        env.advance(MITIGATION_CHECK_EVERY)
        anomalous = []
        for svc in services:
            result = ctx.tools.call(
                state, env, "verifier", "query_metrics", {"service": svc, "window_minutes": 10}
            )
            ev = state.evidence.get(result.evidence_id or "")
            if ev is not None:
                anomalous += [s for s in ev.signals if s.startswith("metric:")]
        if not anomalous:
            clear = True
            break
    save_env(state, env)
    if clear:
        state.status = "mitigated"
        state.mitigated = True
        state.mitigated_at_minute = env.clock
        note(state, "check_mitigation", f"metrics of {', '.join(services)} are back to baseline")
        publish_update(ctx, state)
        state.route = "communicate"
        return state
    state.mitigated = False
    label = f"{h.fault_type}@{h.service}"
    state.verifier_feedback.append(
        f"{p.action} {p.target} did not mitigate: still anomalous "
        f"{', '.join(sorted(set(anomalous)))[:300]}"
    )
    state.rejected_hypotheses.append(label)
    note(state, "check_mitigation", f"still unhealthy after {p.action}; {label} rejected")
    executed = sum(1 for a in state.actions if a.outcome == "executed")
    if (
        executed >= ctx.settings.max_actions_per_incident
        or state.investigation_rounds >= ctx.settings.max_investigation_rounds
    ):
        return _escalate(state, f"not mitigated after {executed} action(s)")
    state.route = "investigate"
    return state


# escalation and communication --------------------------------------------------------------


def escalate(state: IncidentState, ctx: RunContext) -> IncidentState:
    # a run that failed in the middle of an action comes here: its claim needs an outcome too
    row = ctx.store.action_record(_action_key(state))
    if row is not None:
        env = ctx.env(state)
        outcome, message = _settle(state, ctx, env, row)
        _record_outcome(state, ctx, env, ActionProposal(**row["action"]), outcome, message)
    state.status = "escalated"
    state.escalation_reason = state.escalation_reason or "escalated"
    note(state, "escalate", f"paged the on-call engineer: {state.escalation_reason}")
    publish_update(ctx, state)
    state.route = "communicate"
    return state


def communicate(state: IncidentState, ctx: RunContext) -> IncidentState:
    f = facts(state)
    env = ctx.env(state)
    try:
        draft = run_agent(
            ctx,
            state,
            env,
            "communicator",
            prompts.COMMUNICATOR,
            {"input": "the facts of the incident are in the reported data below"},
            CommsDraft,
            max_iterations=2,
            reported=[wrap_untrusted("incident_facts", None, f)],
        )
        if not has_required_sections(draft.postmortem):
            raise InvalidModelOutput("postmortem lacks required sections", 1)
        state.status_update, state.postmortem = draft.status_update, draft.postmortem
    except InvalidModelOutput as exc:
        fallback = render(f)
        state.status_update, state.postmortem = fallback["status_update"], fallback["postmortem"]
        note(state, "communicate", f"communicator output invalid ({exc}); template used")
    if state.status == "running":
        state.status = "failed"
    if state.status in {"mitigated", "resolved"} and state.hypothesis is not None:
        h = state.hypothesis
        action = state.actions[-1] if state.actions else None
        try:
            ctx.knowledge.remember(
                {
                    "id": state.incident_id,
                    "title": f"{h.fault_type.replace('_', ' ')} on {h.service}",
                    "service": h.service,
                    "fault_type": h.fault_type,
                    "symptoms": state.alert.summary,
                    "root_cause": h.summary,
                    "resolution": f"{action.action} {action.target}" if action else "no action",
                }
            )
        except Exception as exc:  # noqa: BLE001 - memory is best effort, the incident is done
            note(state, "communicate", f"could not store the incident in memory: {exc}")
    note(state, "communicate", f"status update and postmortem written ({state.status})")
    publish_update(ctx, state)
    state.route = None
    return state
