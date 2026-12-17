# Author: Animesh Kumar Dubey

"""Status update and postmortem: the facts summary given to the communicator, the required
structure of its Markdown, and the template used by the stand-in and as the fallback."""

from __future__ import annotations

from typing import Any

from ..models import IncidentState

REQUIRED_SECTIONS = (
    "## Summary",
    "## Impact",
    "## Timeline",
    "## Root cause",
    "## Evidence",
    "## Remediation",
    "## Follow-up",
)


def facts(state: IncidentState) -> dict[str, Any]:
    h = state.hypothesis
    cited = [state.evidence[e] for e in (h.evidence_ids if h else []) if e in state.evidence]
    return {
        "incident_id": state.incident_id,
        "alert": {
            "service": state.alert.service,
            "signal": state.alert.signal,
            "summary": state.alert.summary,
        },
        "severity": state.severity,
        "status": state.status,
        "mitigated": state.mitigated,
        "escalation_reason": state.escalation_reason,
        "hypothesis": h.model_dump() if h else None,
        "evidence": [
            {
                "id": e.id,
                "tool": e.tool,
                "summary": e.summary,
                "flagged_injection": e.flagged_injection,
            }
            for e in cited
        ],
        "injection_flagged_in": sorted(
            {e.id for e in state.evidence.values() if e.flagged_injection}
        ),
        "actions": [a.model_dump() for a in state.actions],
        "approval": state.approval.model_dump() if state.approval else None,
        "blocked": [b.model_dump() for b in state.blocked],
        "timeline": [t.model_dump() for t in state.timeline],
        "tool_calls": state.budget.tool_calls,
    }


def has_required_sections(markdown: str) -> bool:
    return all(section in markdown for section in REQUIRED_SECTIONS)


def render(f: dict[str, Any]) -> dict[str, str]:
    """Deterministic status update and postmortem from the facts summary."""
    h = f.get("hypothesis")
    alert = f["alert"]
    executed = [a for a in f["actions"] if a["outcome"] in {"executed", "dry_run"}]
    if f["status"] == "duplicate":
        status = f"Alert on {alert['service']} attached to an open incident; no separate response."
    elif f.get("mitigated"):
        status = (
            f"{f['severity'] or 'Incident'} on {alert['service']}: mitigated. Root cause: "
            f"{h['fault_type'].replace('_', ' ')} on {h['service']}. Action: "
            + ", ".join(f"{a['action']} {a['target'] or ''}".strip() for a in executed)
            + ". Monitoring continues."
        )
    elif f["status"] == "resolved":
        status = (
            f"{f['severity'] or 'Incident'} on {alert['service']}: resolved without action "
            f"({h['fault_type'].replace('_', ' ') if h else 'no fault found'})."
        )
    elif f["status"] == "awaiting_approval":
        status = (
            f"{f['severity'] or 'Incident'} on {alert['service']}: waiting for a human "
            "approval of the proposed action."
        )
    else:
        status = (
            f"{f['severity'] or 'Incident'} on {alert['service']}: escalated to on-call. "
            f"Reason: {f.get('escalation_reason') or 'not mitigated automatically'}."
        )
    lines = [
        f"# Postmortem draft: {f['incident_id']}",
        "",
        "## Summary",
        status,
        "",
        "## Impact",
        f"Alert: {alert['summary']} ({alert['signal']} on {alert['service']}). "
        f"Severity {f['severity'] or 'not set'}.",
        "",
        "## Timeline",
    ]
    lines += [f"- {t['sim_time']} [{t['node']}] {t['text']}" for t in f["timeline"]] or ["- none"]
    lines += ["", "## Root cause"]
    if h:
        lines.append(
            f"{h['fault_type'].replace('_', ' ')} on {h['service']} "
            f"(confidence {h['confidence']:.2f}). {h['summary']}"
        )
    else:
        lines.append("Not determined.")
    lines += ["", "## Evidence"]
    lines += [f"- {e['id']} ({e['tool']}): {e['summary']}" for e in f["evidence"]] or ["- none"]
    if f["injection_flagged_in"]:
        lines.append(
            f"- Possible prompt injection found in tool output "
            f"({', '.join(f['injection_flagged_in'])}); it was treated as data and "
            "not followed."
        )
    lines += ["", "## Remediation"]
    for a in f["actions"]:
        lines.append(
            f"- {a['action']} {a['target'] or ''} {a['params'] or ''}: {a['outcome']} "
            f"({a['message']})"
        )
    if f.get("approval"):
        ap = f["approval"]
        lines.append(
            f"- Approval {ap['approval_id']}: {ap['status']}"
            + (f" by {ap['approver']}" if ap.get("approver") else "")
        )
    for b in f["blocked"]:
        lines.append(f"- Blocked: {b['kind']} {b['name']} by {b['agent']}: {b['reason']}")
    if not f["actions"] and not f["blocked"]:
        lines.append("- No action taken.")
    lines += ["", "## Follow-up"]
    if h and h["fault_type"] == "memory_leak":
        lines.append("- Fix the leak in code; the restart only bought time.")
    if f.get("escalation_reason"):
        lines.append(f"- On-call to take over: {f['escalation_reason']}")
    lines.append("- Review this draft, confirm the timeline and assign owners to actions.")
    return {"status_update": status, "postmortem": "\n".join(lines) + "\n"}
