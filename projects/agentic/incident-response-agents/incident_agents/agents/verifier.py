# Author: Animesh Kumar Dubey

"""The verifier (critic), in code rather than a second model.

It checks two things before anything is executed:

* The hypothesis is supported by the evidence it cites. Each fault type needs particular signals
  (a deploy of the service and a rise of its error rate for a bad deploy, a rising memory metric
  or OOM kills for a leak, and so on). Signals are computed from the structured tool results, so
  the check applies to any model; a hypothesis that cites nothing, cites ids that do not exist, or
  whose citations lack the required signals is sent back to the investigator with what is missing.
* The proposed action matches the hypothesis and the policy: an action the runbooks name for that
  fault, aimed at the right target, not a contraindicated one (flushing a cold cache during a
  stampede), and not denied by the policy engine.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from ..models import ActionProposal, Evidence, Hypothesis
from ..sim.topology import NODES, node

# Each fault type: groups of signal patterns; every group needs at least one match in the cited
# evidence. "{s}" is the hypothesis service, "*" matches any service.
REQUIRED: dict[str, list[list[str]]] = {
    "bad_deploy": [["deploy:{s}:"], ["metric:{s}:error_rate:up", "metric:{s}:latency_p99_ms:up"]],
    "memory_leak": [["metric:{s}:memory_utilization:up", "log:{s}:oom"]],
    "db_pool_exhaustion": [["metric:{s}:db_pool_utilization:up", "log:{s}:pool"]],
    "upstream_outage": [["metric:{s}:success_rate:down", "log:*:upstream:{s}"]],
    "expired_certificate": [["log:*:tls:{s}"]],
    "bad_feature_flag": [["flag:{s}:"], ["metric:{s}:error_rate:up"]],
    "cpu_throttling": [["metric:{s}:cpu_throttling:up"]],
    "cache_stampede": [
        ["metric:{s}:cache_hit_ratio:down", "metric:*:hit_ratio:down", "log:{s}:miss_storm"]
    ],
    "cache_poisoning": [["log:{s}:deserialize"]],
    "transient_spike": [["recovered:{s}:"]],
}

# Where to look when a group is missing (sent back to the investigator as requested checks).
SUGGESTED_CHECK: dict[str, tuple[str, str]] = {
    "deploy": ("get_recent_deploys", "window"),
    "flag": ("get_recent_deploys", "window"),
    "metric": ("query_metrics", "service"),
    "recovered": ("query_metrics", "service"),
    "log": ("search_logs", "service"),
}

COMPATIBLE: dict[str, set[str]] = {
    "bad_deploy": {"rollback_deploy"},
    "memory_leak": {"restart_pods", "rollback_deploy"},
    "db_pool_exhaustion": {"restart_pods"},
    "upstream_outage": {"failover_dependency"},
    "expired_certificate": {"failover_dependency"},
    "bad_feature_flag": {"toggle_feature_flag"},
    "cpu_throttling": {"scale_service"},
    "cache_stampede": {"toggle_feature_flag"},
    "cache_poisoning": {"flush_cache"},
    "transient_spike": {"none"},
    "unknown": set(),
}
CONTRAINDICATED: dict[tuple[str, str], str] = {
    (
        "cache_stampede",
        "flush_cache",
    ): "flushing a cache that is already cold restarts the stampede",
    ("cache_stampede", "restart_pods"): "restarting pods does not warm the cache",
    ("db_pool_exhaustion", "scale_service"): "more replicas open more connections",
    ("cpu_throttling", "restart_pods"): "pods come back on the same contended nodes",
}


@dataclass
class Verdict:
    ok: bool
    problems: list[str] = field(default_factory=list)
    requested_checks: list[dict[str, Any]] = field(default_factory=list)


def _matches(pattern: str, signal: str) -> bool:
    if "*" not in pattern:
        return signal.startswith(pattern)
    head, _, tail = pattern.partition("*")
    if not signal.startswith(head):
        return False
    rest = signal[len(head) :]
    # "*" stands for one service name (no colon)
    name, _, remainder = rest.partition(":")
    return bool(name) and (":" + remainder).startswith(tail) if tail.startswith(":") else False


def check_hypothesis(h: Hypothesis, evidence: dict[str, Evidence]) -> Verdict:
    problems: list[str] = []
    checks: list[dict[str, Any]] = []
    missing = [e for e in h.evidence_ids if e not in evidence]
    if missing:
        problems.append(f"cited evidence does not exist: {', '.join(missing)}")
    cited = [evidence[e] for e in h.evidence_ids if e in evidence]
    if len(cited) < 2:
        problems.append("a hypothesis must cite at least two pieces of evidence")
    if h.service not in NODES:
        problems.append(f"unknown service {h.service!r}")
        return Verdict(False, problems)
    if h.fault_type == "unknown":
        problems.append("the root cause is unknown")
        return Verdict(False, problems)
    signals = [s for ev in cited for s in ev.signals]
    for group in REQUIRED[h.fault_type]:
        patterns = [p.replace("{s}", h.service) for p in group]
        if not any(_matches(p, s) for p in patterns for s in signals):
            problems.append(f"no cited evidence shows {' or '.join(patterns)}")
            kind = patterns[0].split(":")[0]
            tool, arg = SUGGESTED_CHECK.get(kind, ("query_metrics", "service"))
            args = {"window_minutes": 120} if arg == "window" else {"service": h.service}
            if tool == "search_logs":
                caller = h.details.get("caller")
                if isinstance(caller, str) and caller in NODES:
                    args = {"service": caller}
            checks.append({"tool": tool, "args": args})
    if h.fault_type == "transient_spike" and any(
        s.startswith(f"metric:{h.service}:") for s in signals
    ):
        problems.append(f"{h.service} is still anomalous, so the spike is not over")
    if h.fault_type in {"upstream_outage"} or (
        h.fault_type == "expired_certificate" and node(h.service).kind == "external"
    ):
        caller = h.details.get("caller")
        if (
            not isinstance(caller, str)
            or caller not in NODES
            or h.service not in node(caller).depends_on
        ):
            problems.append(f"details.caller must name the service that calls {h.service}")
    if h.fault_type in {"cache_stampede", "cache_poisoning"}:
        cache = h.details.get("cache")
        if not isinstance(cache, str) or cache not in NODES or node(cache).kind != "cache":
            problems.append("details.cache must name the cache")
    if h.fault_type == "bad_feature_flag" and not h.details.get("flag"):
        problems.append("details.flag must name the flag that changed")
    return Verdict(not problems, problems, checks)


def check_action(h: Hypothesis, p: ActionProposal) -> Verdict:
    """Is the proposal the kind of action that addresses this hypothesis, aimed correctly?"""
    if p.action == "escalate":
        return Verdict(True)
    problems: list[str] = []
    allowed = COMPATIBLE.get(h.fault_type, set())
    reason = CONTRAINDICATED.get((h.fault_type, p.action))
    if reason:
        problems.append(f"{p.action} is contraindicated for {h.fault_type}: {reason}")
    elif p.action not in allowed:
        problems.append(
            f"{p.action} does not address {h.fault_type} "
            f"(expected one of {', '.join(sorted(allowed)) or 'escalate'})"
        )
    if (
        p.action in {"rollback_deploy", "restart_pods", "scale_service", "toggle_feature_flag"}
        and p.target != h.service
    ):
        problems.append(f"{p.action} must target {h.service}, not {p.target}")
    wrong_failover = p.target != h.details.get("caller") or p.params.get("dependency") != h.service
    if p.action == "failover_dependency" and wrong_failover:
        problems.append(f"failover must be done by {h.details.get('caller')} away from {h.service}")
    if p.action == "flush_cache" and p.target != h.details.get("cache"):
        problems.append(f"flush_cache must target {h.details.get('cache')}")
    flag_left_on = (
        p.params.get("flag") != h.details.get("flag") or p.params.get("enabled") is not False
    )
    if p.action == "toggle_feature_flag" and h.fault_type == "bad_feature_flag" and flag_left_on:
        problems.append(f"the flag {h.details.get('flag')} must be switched off")
    return Verdict(not problems, problems)
