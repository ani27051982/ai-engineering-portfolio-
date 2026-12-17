# Author: Animesh Kumar Dubey

"""The nodes of the incident graph. Each takes the state and the run context and returns the state.

Model-driven agents (triage, investigator, remediator, communicator) run through ``run_agent``;
the verifier (critic), the policy gate, the executor and the mitigation check are code. A node
records its decision in ``state.route``; the graph's routers read it and the graph refuses a
route the node is not allowed to take.
"""

from __future__ import annotations

from typing import Any

from ..llm.guard import InvalidModelOutput
from ..models import (
    ActionProposal,
    ApprovalRef,
    BlockedAttempt,
    CommsDraft,
    ExecutedAction,
    Hypothesis,
    IncidentState,
    TriageDecision,
    new_id,
)
from ..policy.engine import catalog_for_prompt
from ..sim.environment import ACTION_MINUTES, iso
from ..sim.topology import NODES, downstream, node
from ..store.base import ConflictError
from . import prompts
from .communicator import facts, has_required_sections, render
from .runtime import RunContext, note, run_agent, save_env
from .verifier import check_action, check_hypothesis

MAX_REMEDIATION_ROUNDS = 2
MITIGATION_CHECKS = 3
MITIGATION_CHECK_EVERY = 3  # simulated minutes between checks


# helpers -------------------------------------------------------------------------------------


def publish_update(ctx: RunContext, state: IncidentState) -> None:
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


def audit(
    ctx: RunContext,
    state: IncidentState,
    actor: str,
    kind: str,
    name: str,
    args: dict[str, Any],
    outcome: str,
    reason: str | None = None,
) -> None:
    ctx.store.append_audit(
        {
            "incident_id": state.incident_id,
            "run_id": state.run_id,
            "actor": actor,
            "kind": kind,
            "name": name,
            "args": args,
            "outcome": outcome,
            "reason": reason,
        }
    )


def _escalate(state: IncidentState, reason: str) -> IncidentState:
    state.escalation_reason = state.escalation_reason or reason
    state.route = "escalate"
    return state


def _related(a: str, b: str) -> bool:
    """Two alerts are about the same problem if one service depends on the other."""
    if a == b:
        return True
    return any(n == b for n, _ in downstream(a, 4)) or any(n == a for n, _ in downstream(b, 4))


# triage --------------------------------------------------------------------------------------


def triage(state: IncidentState, ctx: RunContext) -> IncidentState:
    for other in ctx.store.open_incidents(ctx.scenario.id):
        if other["id"] != state.incident_id and _related(state.alert.service, other["service"]):
            state.status = "duplicate"
            state.duplicate_of = other["id"]
            state.route = "communicate"
            note(state, "triage", f"duplicate of {other['id']} ({other['service']} is related)")
            publish_update(ctx, state)
            return state
    env = ctx.env(state)
    try:
        decision = run_agent(
            ctx,
            state,
            env,
            "triage",
            prompts.TRIAGE,
            {"alert": state.alert.model_dump(mode="json")},
            TriageDecision,
            max_iterations=4,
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
    known = (
        [
            {
                "id": e.id,
                "tool": e.tool,
                "args": e.args,
                "summary": e.summary,
                "signals": e.signals,
                "data": e.data,
            }
            for e in state.evidence.values()
            if e.agent == "investigator"
        ]
        if state.investigation_rounds > 1
        else []
    )
    payload = {
        "alert": state.alert.model_dump(mode="json"),
        "alert_time": iso(state.alert_minute),
        "now": iso(env.clock),
        "round": state.investigation_rounds,
        "verifier_feedback": state.verifier_feedback[-4:],
        "requested_checks": state.requested_checks,
        "rejected_hypotheses": state.rejected_hypotheses,
        "scratchpad": ctx.coord.scratch_read(state.run_id),
        "known_evidence": known,
    }
    try:
        h = run_agent(ctx, state, env, "investigator", prompts.INVESTIGATOR, payload, Hypothesis)
    except InvalidModelOutput as exc:
        save_env(state, env)
        return _escalate(state, f"investigator gave no usable hypothesis: {exc}")
    save_env(state, env)
    state.hypothesis = h
    state.hypothesis_history.append(h)
    state.requested_checks = []
    ctx.coord.scratch_write(
        state.run_id,
        f"round{state.investigation_rounds}",
        {
            "hypothesis": f"{h.fault_type}@{h.service}",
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


def verify_hypothesis(state: IncidentState, ctx: RunContext) -> IncidentState:
    h = state.hypothesis
    assert h is not None
    verdict = check_hypothesis(h, state.evidence)
    label = f"{h.fault_type}@{h.service}"
    if verdict.ok:
        note(state, "verify_hypothesis", f"accepted {label}: the cited evidence supports it")
        state.route = "remediate"
        return state
    state.verifier_feedback.append(f"rejected {label}: " + "; ".join(verdict.problems))
    state.requested_checks = verdict.requested_checks
    earlier = [x for x in state.hypothesis_history[:-1] if f"{x.fault_type}@{x.service}" == label]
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
        "hypothesis": h.model_dump(),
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
        )
    except InvalidModelOutput as exc:
        save_env(state, env)
        return _escalate(state, f"remediator gave no usable proposal: {exc}")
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


def await_approval(state: IncidentState, ctx: RunContext) -> IncidentState:
    from ..engine.graph import Interrupt

    p, decision = state.proposal, state.policy
    assert p is not None and decision is not None
    if state.approval is None:
        existing = ctx.store.pending_approval(state.incident_id)
        if existing and existing["run_id"] == state.run_id:
            approval_id = existing["id"]  # created before a crash, adopt it
        else:
            approval_id = new_id("apr")
            try:
                ctx.store.create_approval(
                    {
                        "id": approval_id,
                        "incident_id": state.incident_id,
                        "run_id": state.run_id,
                        "action": p.model_dump(),
                        "risk": decision.risk,
                        "reasons": decision.reasons,
                    }
                )
            except ConflictError:
                return _escalate(state, "another approval is already pending for this incident")
            audit(
                ctx,
                state,
                "policy",
                "approval",
                p.action,
                {"target": p.target, "params": p.params, "approval_id": approval_id},
                "requested",
                "; ".join(decision.reasons),
            )
            ctx.publisher.publish(
                "action.requested",
                state.incident_id,
                {
                    "incident_id": state.incident_id,
                    "run_id": state.run_id,
                    "approval_id": approval_id,
                    "action": {"action": p.action, "target": p.target, "params": p.params},
                    "risk": decision.risk,
                    "needs_approval": True,
                    "reasons": decision.reasons,
                },
                correlation_id=state.run_id,
            )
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
    p = state.proposal
    assert p is not None
    env = ctx.env(state)
    key = f"{state.run_id}:action:{len(state.actions) + 1}"
    record = ctx.store.action_record(key)
    if record is None:
        executed = sum(1 for a in state.actions if a.outcome in {"executed", "dry_run"})
        decision = ctx.policy.evaluate(p, replicas=env.replicas, executed_for_incident=executed)
        approved = state.approval is not None and state.approval.status == "approved"
        if decision.verdict == "deny" or (decision.verdict == "needs_approval" and not approved):
            reason = decision.reasons[0] if decision.verdict == "deny" else "approval missing"
            state.blocked.append(
                BlockedAttempt(
                    agent="executor",
                    kind="action",
                    name=p.action,
                    reason=reason,
                    sim_minute=env.clock,
                )
            )
            audit(
                ctx,
                state,
                "executor",
                "action",
                p.action,
                {"target": p.target, "params": p.params},
                "denied",
                reason,
            )
            return _escalate(state, f"re-check before execution denied {p.action}: {reason}")
        if not ctx.policy.consume():
            audit(
                ctx,
                state,
                "executor",
                "action",
                p.action,
                {"target": p.target, "params": p.params},
                "denied",
                "action rate limit",
            )
            return _escalate(state, "global action rate limit reached")
        if ctx.settings.dry_run:
            outcome, message, ok = "dry_run", "dry run: nothing was changed", True
        else:
            result = env.apply_action(p.action, p.target, p.params)
            outcome = "executed" if result.ok else "failed"
            message, ok = result.message, result.ok
        record = {
            "incident_id": state.incident_id,
            "run_id": state.run_id,
            "action": p.model_dump(),
            "outcome": outcome,
            "message": message,
            "sim_minute": env.clock,
        }
        if not ctx.store.record_action(key, record):
            record = ctx.store.action_record(key) or record  # another worker won the race
        audit(
            ctx,
            state,
            "executor",
            "action",
            p.action,
            {"target": p.target, "params": p.params, "idempotency_key": key},
            outcome,
            message,
        )
        ctx.publisher.publish(
            "action.executed",
            state.incident_id,
            {
                "incident_id": state.incident_id,
                "run_id": state.run_id,
                "idempotency_key": key,
                "action": {"action": p.action, "target": p.target, "params": p.params},
                "outcome": outcome,
                "message": message,
                "sim_minute": env.clock,
            },
            correlation_id=state.run_id,
        )
    else:
        # The ledger says this action already ran (the process died before the checkpoint):
        # restore its effect on the simulated estate, do not run or announce it again.
        outcome, message = record["outcome"], record["message"]
        ok = outcome in {"executed", "dry_run"}
        if outcome == "executed":
            env.apply_action(p.action, p.target, p.params, minute=record["sim_minute"])
        note(state, "execute", f"action {key} found in the ledger; not executed again")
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
            idempotency_key=key,
            approval_id=state.approval.approval_id if state.approval else None,
        )
    )
    note(state, "execute", f"{p.action} {p.target}: {outcome} ({message})")
    if not ok:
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
            ctx, state, env, "communicator", prompts.COMMUNICATOR, f, CommsDraft, max_iterations=2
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
