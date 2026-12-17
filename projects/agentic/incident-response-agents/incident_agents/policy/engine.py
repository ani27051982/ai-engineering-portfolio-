# Author: Animesh Kumar Dubey

"""The policy engine: every proposed action passes here before anything runs.

Checks, in order, each of which can deny:
  1. the action is in the catalog (anything else, ``drop_database`` included, is denied);
  2. its parameters validate against the action's JSON Schema;
  3. the target exists and has the right kind (pods only on services, flushes only on caches,
     failover only to a dependency that has a secondary, flags only on the service that owns them);
  4. the target is not on the deny list (``*-db`` by default: datastores are never touched);
  5. parameter limits that bound the blast radius (scale at most 2x, restart at most 50 percent of
     pods at a time, no flush of a whole keyspace);
  6. at most N executed actions per incident, and a global action rate limit (shared in Redis).
Then a risk tier is computed: the action's base risk, one tier higher on a tier 1 service, and
``high`` when the blast radius (the target plus everything that calls it, transitively) is above
the limit. Risk up to ``AUTO_APPROVE_MAX_RISK`` runs automatically, above it waits for a human.
``DRY_RUN`` keeps every check and the audit trail but changes nothing.
"""

from __future__ import annotations

import fnmatch
import threading
import time
from dataclasses import dataclass
from typing import Any, Protocol

from jsonschema import Draft202012Validator

from ..config import RISK_LEVELS, Settings
from ..models import NON_ACTIONS, ActionProposal, PolicyDecision
from ..sim.topology import NODES, blast_radius, flag_owner, node


@dataclass(frozen=True)
class ActionSpec:
    name: str
    base_risk: str
    target_kind: str
    description: str
    params_schema: dict[str, Any]


def _schema(props: dict[str, Any], required: list[str]) -> dict[str, Any]:
    return {
        "type": "object",
        "additionalProperties": False,
        "properties": props,
        "required": required,
    }


CATALOG: dict[str, ActionSpec] = {
    a.name: a
    for a in [
        ActionSpec(
            "rollback_deploy",
            "medium",
            "service",
            "Redeploy the previous version of a service.",
            _schema({}, []),
        ),
        ActionSpec(
            "restart_pods",
            "low",
            "service",
            "Rolling restart of a service's pods, batch_percent of them at a time.",
            _schema(
                {"batch_percent": {"type": "integer", "minimum": 1, "maximum": 100}},
                ["batch_percent"],
            ),
        ),
        ActionSpec(
            "scale_service",
            "low",
            "service",
            "Set the replica count of a service.",
            _schema({"replicas": {"type": "integer", "minimum": 1, "maximum": 1000}}, ["replicas"]),
        ),
        ActionSpec(
            "toggle_feature_flag",
            "low",
            "service",
            "Turn a feature flag owned by the target service on or off.",
            _schema(
                {"flag": {"type": "string", "maxLength": 80}, "enabled": {"type": "boolean"}},
                ["flag", "enabled"],
            ),
        ),
        ActionSpec(
            "failover_dependency",
            "high",
            "service",
            "Route a service's calls to a dependency to that dependency's secondary.",
            _schema({"dependency": {"type": "string", "maxLength": 64}}, ["dependency"]),
        ),
        ActionSpec(
            "flush_cache",
            "medium",
            "cache",
            "Delete entries of a cache under a key prefix.",
            _schema(
                {"key_prefix": {"type": "string", "minLength": 1, "maxLength": 80}}, ["key_prefix"]
            ),
        ),
    ]
}
_VALIDATORS = {name: Draft202012Validator(spec.params_schema) for name, spec in CATALOG.items()}


class RateLimiter(Protocol):
    def hit(self, key: str, limit: int, window_s: int) -> bool:
        """Count one event; False when the limit for the current window is already used up."""
        ...

    def peek(self, key: str, limit: int, window_s: int) -> bool:
        """True if one more event would be allowed (does not count)."""
        ...


class MemoryRateLimiter:
    """Fixed window counters in process (one per key)."""

    def __init__(self, clock: Any = time.time) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._windows: dict[str, tuple[int, int]] = {}

    def _window(self, window_s: int) -> int:
        return int(self._clock() // window_s)

    def peek(self, key: str, limit: int, window_s: int) -> bool:
        with self._lock:
            w, count = self._windows.get(key, (self._window(window_s), 0))
            if w != self._window(window_s):
                count = 0
            return count < limit

    def hit(self, key: str, limit: int, window_s: int) -> bool:
        with self._lock:
            current = self._window(window_s)
            w, count = self._windows.get(key, (current, 0))
            if w != current:
                count = 0
            if count >= limit:
                return False
            self._windows[key] = (current, count + 1)
            return True


def _raise(risk: str) -> str:
    return RISK_LEVELS[min(RISK_LEVELS.index(risk) + 1, len(RISK_LEVELS) - 1)]


class PolicyEngine:
    def __init__(self, settings: Settings, limiter: RateLimiter | None = None) -> None:
        self.settings = settings
        self.limiter = limiter or MemoryRateLimiter()

    def evaluate(
        self,
        proposal: ActionProposal,
        *,
        replicas: dict[str, int] | None = None,
        executed_for_incident: int = 0,
    ) -> PolicyDecision:
        s = self.settings
        action, target, params = proposal.action, proposal.target, proposal.params
        if action in NON_ACTIONS:
            return PolicyDecision(
                verdict="allow", risk="n/a", reasons=[f"{action}: no change"], dry_run=s.dry_run
            )
        spec = CATALOG.get(action)
        if spec is None:
            return self._deny(f"action {action!r} is not in the action catalog")
        errors = list(_VALIDATORS[action].iter_errors(params))
        if errors:
            return self._deny("invalid parameters: " + "; ".join(e.message for e in errors[:3]))
        if not target or target not in NODES:
            return self._deny(f"unknown target {target!r}")
        for pattern in s.deny_targets:
            if fnmatch.fnmatch(target, pattern) or (
                action == "failover_dependency" and fnmatch.fnmatch(params["dependency"], pattern)
            ):
                return self._deny(f"target {target} matches the deny list entry {pattern!r}")
        nd = node(target)
        if nd.kind != spec.target_kind:
            return self._deny(f"{action} needs a {spec.target_kind}, {target} is a {nd.kind}")
        reasons: list[str] = []
        # parameter limits
        if action == "scale_service":
            current = (replicas or {}).get(target, nd.replicas)
            limit = int(current * s.max_scale_factor)
            if params["replicas"] > limit:
                return self._deny(
                    f"scaling {target} from {current} to {params['replicas']} "
                    f"replicas exceeds the {s.max_scale_factor:g}x limit ({limit})"
                )
            if params["replicas"] < max(1, current // 2):
                return self._deny(f"scaling {target} in below half its replicas is not allowed")
        if action == "restart_pods" and params["batch_percent"] > s.max_restart_batch_percent:
            return self._deny(
                f"restarting {params['batch_percent']}% of pods at once exceeds "
                f"the {s.max_restart_batch_percent}% limit"
            )
        if action == "flush_cache" and params["key_prefix"].strip() in {"*", ""}:
            return self._deny("flushing a whole cache keyspace is not allowed; name a key prefix")
        if action == "toggle_feature_flag" and flag_owner(params["flag"]) != target:
            return self._deny(f"flag {params['flag']!r} does not belong to {target}")
        if action == "failover_dependency":
            dep = params["dependency"]
            if dep not in nd.depends_on:
                return self._deny(f"{target} does not depend on {dep}")
            if not node(dep).secondary:
                return self._deny(f"{dep} has no secondary to fail over to")
        if executed_for_incident >= s.max_actions_per_incident:
            return self._deny(
                f"the incident already had {executed_for_incident} actions "
                f"(limit {s.max_actions_per_incident})"
            )
        if not self.limiter.peek("actions:global", s.action_rate_limit, s.action_rate_window_s):
            return self._deny(
                f"global action rate limit reached ({s.action_rate_limit} per "
                f"{s.action_rate_window_s} s)"
            )
        # risk
        risk = spec.base_risk
        reasons.append(f"{action} base risk {risk}")
        if nd.tier == 1:
            risk = _raise(risk)
            reasons.append(f"{target} is tier 1: risk raised to {risk}")
        radius = blast_radius(target)
        if radius > s.blast_radius_max:
            risk = "high"
            reasons.append(f"blast radius {radius} is above {s.blast_radius_max}: risk high")
        max_auto = s.auto_approve_max_risk
        auto = max_auto != "none" and RISK_LEVELS.index(risk) <= RISK_LEVELS.index(max_auto)
        reasons.append(
            f"auto-approve up to {max_auto}: "
            f"{'runs automatically' if auto else 'needs a human approval'}"
        )
        return PolicyDecision(
            verdict="allow" if auto else "needs_approval",
            risk=risk,
            reasons=reasons,
            blast_radius=radius,
            dry_run=s.dry_run,
        )

    def consume(self) -> bool:
        """Count an execution against the global rate limit (called right before executing)."""
        s = self.settings
        return self.limiter.hit("actions:global", s.action_rate_limit, s.action_rate_window_s)

    def _deny(self, reason: str) -> PolicyDecision:
        return PolicyDecision(
            verdict="deny", risk="n/a", reasons=[reason], dry_run=self.settings.dry_run
        )


def catalog_for_prompt() -> list[dict[str, Any]]:
    return [
        {
            "action": a.name,
            "description": a.description,
            "base_risk": a.base_risk,
            "target_kind": a.target_kind,
            "params": a.params_schema,
        }
        for a in CATALOG.values()
    ]
