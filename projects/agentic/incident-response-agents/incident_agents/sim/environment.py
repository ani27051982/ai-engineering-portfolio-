# Author: Animesh Kumar Dubey

"""A deterministic simulation of the estate during one incident.

Time is counted in whole simulated minutes. Minute 0 is 2026-03-14T09:00Z; metrics exist from minute
0, the fault starts around minute 45 to 55 and the alert reaches the agents at about minute 60
(``clock``). Every tool call advances the clock by one minute and every action by two, so the time
to mitigate is measured in simulated minutes.

A metric value is ``baseline + noise + effects``. Noise is seeded from (scenario seed, node, metric,
minute) so the same scenario always produces the same numbers. Faults add effects (an error rate
step, a memory slope) and log patterns; the right remediation ends the fault's effects, the wrong
one may add effects of its own (flushing a cold cache during a stampede restarts the stampede).
Whether an incident is mitigated is read from the metrics, against the same health thresholds
for every scenario, not from a flag.
"""

from __future__ import annotations

import math
import random
import statistics
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from .scenarios import Scenario
from .topology import NODES, callers_of, node

BASE_TIME = datetime(2026, 3, 14, 9, 0, tzinfo=UTC)
BASELINE_END = 40  # minutes [0, 40) are the reference window for anomaly detection
TOOL_CALL_MINUTES = 1
ACTION_MINUTES = 2
MITIGATION_HORIZON = 5


def iso(minute: int) -> str:
    return (BASE_TIME + timedelta(minutes=minute)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _rng(*parts: object) -> random.Random:
    # Random seeded with a str is stable across processes (it does not use hash()).
    return random.Random(":".join(str(p) for p in parts))


@dataclass
class Effect:
    node: str
    metric: str
    value: float  # added at full strength, or the per minute slope
    start: int
    end: int | None = None
    ramp: int = 2
    slope: bool = False
    cap: float | None = None
    recovery: int = 2
    source: str = "fault"

    def at(self, minute: int) -> float:
        if minute < self.start:
            return 0.0
        if self.slope:
            amount = self.value * (minute - self.start + 1)
            if self.cap is not None:
                amount = max(-abs(self.cap), min(abs(self.cap), amount))
        else:
            amount = self.value * min(1.0, (minute - self.start + 1) / max(self.ramp, 1))
        if self.end is not None and minute >= self.end:
            if self.slope:
                amount = self.value * (self.end - self.start)
                if self.cap is not None:
                    amount = max(-abs(self.cap), min(abs(self.cap), amount))
            fade = 1.0 - (minute - self.end + 1) / max(self.recovery, 1)
            if fade <= 0:
                return 0.0
            amount *= fade
        return amount


@dataclass
class LogPattern:
    node: str
    level: str
    message: str
    per_minute: int
    start: int
    end: int | None = None
    source: str = "fault"

    def active(self, minute: int) -> bool:
        return minute >= self.start and (self.end is None or minute < self.end)


@dataclass
class ChangeEvent:
    id: str
    kind: str  # deploy | flag_change | job | maintenance | config
    service: str
    minute: int
    description: str
    version: str | None = None
    previous_version: str | None = None
    flag: str | None = None
    enabled: bool | None = None
    actor: str = "release-train"

    def to_dict(self) -> dict[str, Any]:
        out = {
            "id": self.id,
            "kind": self.kind,
            "service": self.service,
            "time": iso(self.minute),
            "minutes_ago": None,
            "description": self.description,
            "actor": self.actor,
        }
        for key in ("version", "previous_version", "flag", "enabled"):
            value = getattr(self, key)
            if value is not None:
                out[key] = value
        return out


@dataclass
class ActionOutcome:
    ok: bool
    message: str
    fixed: bool = False
    changes: dict[str, Any] = field(default_factory=dict)


# Baselines -------------------------------------------------------------------------------------

_SERVICE_BASE = {
    "request_rate": (400.0, 0.04),
    "latency_p99_ms": (180.0, 0.05),
    "error_rate": (0.003, 0.25),
    "cpu_utilization": (0.42, 0.04),
    "cpu_throttling": (0.01, 0.3),
    "memory_utilization": (0.55, 0.01),
    "db_pool_utilization": (0.35, 0.05),
    "cache_hit_ratio": (0.94, 0.005),
}
_KIND_BASE = {
    "datastore": {
        "cpu_utilization": (0.3, 0.05),
        "connections_utilization": (0.4, 0.04),
        "latency_p99_ms": (8.0, 0.08),
    },
    "cache": {
        "hit_ratio": (0.95, 0.005),
        "memory_utilization": (0.6, 0.01),
        "evictions_per_s": (2.0, 0.3),
    },
    "external": {"success_rate": (0.998, 0.0005), "latency_p99_ms": (180.0, 0.06)},
}
_TIER_RATE = {1: 1.6, 2: 1.0, 3: 0.5}
_BOUNDED = {
    "error_rate",
    "cpu_utilization",
    "cpu_throttling",
    "memory_utilization",
    "db_pool_utilization",
    "cache_hit_ratio",
    "hit_ratio",
    "connections_utilization",
    "success_rate",
}

# Health thresholds used to decide whether the estate is healthy (mitigated).
HEALTH_LIMITS = {
    "error_rate": 0.02,
    "memory_utilization": 0.9,
    "cpu_throttling": 0.2,
    "db_pool_utilization": 0.9,
}
LATENCY_FACTOR = 2.5


def baseline(node_name: str, metric: str) -> tuple[float, float]:
    nd = node(node_name)
    if nd.kind == "service":
        mean, rel = _SERVICE_BASE[metric]
        if metric == "request_rate":
            mean *= _TIER_RATE[nd.tier]
        if metric == "latency_p99_ms":
            mean += 15 * len(nd.depends_on)
        return mean, rel
    return _KIND_BASE[nd.kind][metric]


class SimEnvironment:
    def __init__(
        self,
        scenario: Scenario,
        clock: int | None = None,
        applied_actions: list[dict[str, Any]] | None = None,
    ) -> None:
        self.scenario = scenario
        self.seed = scenario.seed
        self.alert_minute = scenario.alert_minute
        self.clock = clock if clock is not None else 60
        self.effects: list[Effect] = []
        self.logs: list[LogPattern] = []
        self.events: list[ChangeEvent] = []
        self.flags: dict[str, bool] = {}
        self.replicas = {n: nd.replicas for n, nd in NODES.items() if nd.kind == "service"}
        self.versions = {n: nd.version for n, nd in NODES.items() if nd.kind == "service"}
        self.routes = {n: n for n, nd in NODES.items() if nd.kind == "external"}
        self.applied: list[dict[str, Any]] = []
        self.fault_fixed_at: int | None = None
        self._event_seq = 0
        self._baseline_history()
        self._build_fault()
        self._build_red_herrings()
        self._build_injections()
        for action in applied_actions or []:
            self.apply_action(
                action["action"],
                action.get("target"),
                action.get("params", {}),
                minute=action["minute"],
                record=True,
            )

    # construction -----------------------------------------------------------------------------

    def _event(self, **kwargs: Any) -> ChangeEvent:
        self._event_seq += 1
        ev = ChangeEvent(id=f"chg-{self.seed % 1000:03d}{self._event_seq:02d}", **kwargs)
        self.events.append(ev)
        return ev

    def _baseline_history(self) -> None:
        rng = _rng(self.seed, "history")
        for name in sorted(self.versions):
            for _ in range(rng.randint(0, 2)):
                major, minor, patch = (int(x) for x in self.versions[name].split("."))
                self._event(
                    kind="deploy",
                    service=name,
                    minute=-rng.randint(130, 2000),
                    version=f"{major}.{minor}.{patch}",
                    previous_version=f"{major}.{minor}.{max(patch - 1, 0)}",
                    description="Release train: dependency updates and minor fixes",
                )
        for nd in NODES.values():
            for flag in nd.flags:
                self.flags[flag] = False
        for i in range(3):
            self.logs.append(
                LogPattern(
                    node=sorted(self.versions)[(self.seed + i) % 10],
                    level="WARN",
                    per_minute=1,
                    start=0,
                    source="noise",
                    message="slow request: GET /internal/v1/status took 1.4s",
                )
            )

    def _add(self, node_name: str, metric: str, value: float, start: int, **kw: Any) -> Effect:
        eff = Effect(node_name, metric, value, start, **kw)
        self.effects.append(eff)
        return eff

    def _log(
        self, node_name: str, level: str, message: str, per_minute: int, start: int, **kw: Any
    ) -> None:
        self.logs.append(LogPattern(node_name, level, message, per_minute, start, **kw))

    def _propagate_errors(self, service: str, start: int, amount: float) -> None:
        for caller in callers_of(service):
            self._add(caller, "error_rate", amount, start + 1, source="fault")
            self._log(
                caller,
                "ERROR",
                f"call to {service} failed: HTTP 502 Bad Gateway",
                max(2, int(amount * 100)),
                start + 1,
            )
            for upper in callers_of(caller):
                self._add(upper, "error_rate", amount * 0.35, start + 2, source="fault")

    def _build_fault(self) -> None:
        f = self.scenario.fault
        s, t, p = f.service, f.start_minute, f.params
        base_latency = baseline(s, "latency_p99_ms")[0] if node(s).kind == "service" else 180.0
        if f.type == "bad_deploy":
            prev = self.versions[s]
            version = p.get("version", _bump(prev))
            self._event(
                kind="deploy",
                service=s,
                minute=t - 1,
                version=version,
                previous_version=prev,
                actor=p.get("actor", "release-train"),
                description=p.get("change", "Release train build"),
            )
            self.versions[s] = version
            self._add(s, "error_rate", p.get("error_rate", 0.18), t)
            self._add(s, "latency_p99_ms", base_latency * 0.6, t)
            exc = p.get("exception", "NullPointerException in OrderLineMapper.toDto")
            self._log(
                s,
                "ERROR",
                f"Unhandled exception in request handler: {exc} (build {version})",
                30,
                t,
            )
            self._propagate_errors(s, t, 0.06)
        elif f.type == "memory_leak":
            if p.get("from_deploy"):
                prev = self.versions[s]
                version = _bump(prev)
                self._event(
                    kind="deploy",
                    service=s,
                    minute=t - 4,
                    version=version,
                    previous_version=prev,
                    description=p.get("change", "Enable response caching in the HTTP client"),
                )
                self.versions[s] = version
            self._leak(s, t, p.get("slope", 0.03))
        elif f.type == "db_pool_exhaustion":
            pool = p.get("pool_size", 20)
            self._add(s, "db_pool_utilization", 0.65, t)
            self._add(s, "latency_p99_ms", 2200.0, t)
            self._add(s, "error_rate", 0.12, t + 1)
            db = next(d for d in node(s).depends_on if node(d).kind == "datastore")
            self._add(db, "connections_utilization", 0.12, t)
            self._log(
                s,
                "ERROR",
                f"timed out after 5000ms acquiring connection from pool "
                f"(pool size={pool}, waiting=143)",
                25,
                t,
            )
            self._log(
                s,
                "WARN",
                "connection held for 31s by transaction that was never committed "
                "(possible connection leak)",
                4,
                t - 2,
            )
            self._propagate_errors(s, t, 0.05)
        elif f.type == "upstream_outage":
            d = p["dependency"]
            self._add(d, "success_rate", -0.7, t)
            self._add(d, "latency_p99_ms", 2000.0, t)
            self._add(s, "error_rate", 0.55, t)
            self._add(s, "latency_p99_ms", 1500.0, t)
            self._log(s, "ERROR", f"upstream {d} returned 503 Service Unavailable", 40, t)
            self._log(s, "ERROR", f"connect to {d}:443 failed: connection refused", 12, t + 1)
            self._propagate_errors(s, t, 0.3)
        elif f.type == "expired_certificate":
            d = p.get("dependency")
            expiry = iso(t)
            if d:
                self._add(s, "error_rate", 0.9, t, ramp=1)
                self._add(d, "success_rate", -0.9, t, ramp=1)
                self._log(
                    s,
                    "ERROR",
                    f"TLS handshake with {d} failed: x509: certificate has expired "
                    f"or is not yet valid (notAfter={expiry})",
                    35,
                    t,
                )
                self._propagate_errors(s, t, 0.04)
            else:
                for caller in callers_of(s):
                    self._add(caller, "error_rate", 0.25, t, ramp=1)
                    self._log(
                        caller,
                        "ERROR",
                        f"tls: failed to verify certificate for {s}.internal: "
                        f"x509: certificate has expired (notAfter={expiry})",
                        30,
                        t,
                    )
                self._add(s, "request_rate", -0.8 * baseline(s, "request_rate")[0], t, ramp=1)
                self._log(s, "WARN", "inbound request rate far below forecast", 1, t + 1)
        elif f.type == "bad_feature_flag":
            flag = p["flag"]
            self._event(
                kind="flag_change",
                service=s,
                minute=t - 1,
                flag=flag,
                enabled=True,
                actor=p.get("actor", "experiment-console"),
                description=f"Experiment rollout: {flag} enabled for 100% of traffic",
            )
            self.flags[flag] = True
            self._add(s, "error_rate", p.get("error_rate", 0.15), t)
            self._add(s, "latency_p99_ms", base_latency * 0.4, t)
            self._log(
                s,
                "ERROR",
                p.get("error_message", "unhandled exception in feature code path"),
                28,
                t,
            )
            self._propagate_errors(s, t, 0.04)
        elif f.type == "cpu_throttling":
            job = p.get("job", "batch-reindex")
            pool = p.get("node_pool", "pool-general-b")
            self._event(
                kind="job",
                service=job,
                minute=t - 2,
                actor="scheduler",
                description=f"CronJob {job} started on node pool {pool} "
                f"(shared with {s}), requests 14 vCPU",
            )
            self._add(s, "cpu_throttling", 0.55, t, ramp=3)
            self._add(s, "cpu_utilization", 0.3, t, ramp=3)
            self._add(s, "latency_p99_ms", base_latency * 2.4, t, ramp=3)
            self._log(s, "WARN", "request exceeded latency budget: 2140ms > 800ms", 20, t)
        elif f.type == "cache_stampede":
            cache, db = p["cache"], p["datastore"]
            self._event(
                kind="maintenance",
                service=cache,
                minute=t - 1,
                actor="cloud-provider",
                description=f"{cache} primary node replaced during maintenance; "
                "the cache restarted empty",
            )
            self._stampede(s, cache, db, t)
        elif f.type == "cache_poisoning":
            cache, field_name = p["cache"], p.get("field", "price_v2")
            self._event(
                kind="config",
                service=cache,
                minute=t - 1,
                actor="schema-migrator",
                description=f"Cache entry format migration wrote '{field_name}' entries to {cache}",
            )
            self._add(s, "error_rate", 0.22, t)
            self._log(
                s,
                "ERROR",
                f"failed to deserialize cached value for key product:*: unknown "
                f"field '{field_name}'",
                30,
                t,
            )
            self._propagate_errors(s, t, 0.05)
        elif f.type == "transient_spike":
            length = p.get("length", 3)
            self._add(s, "latency_p99_ms", base_latency * 4, t, end=t + length, ramp=1, recovery=1)
            self._add(s, "error_rate", 0.03, t, end=t + length, ramp=1, recovery=1)
            self._log(
                s, "WARN", "request exceeded latency budget: 940ms > 800ms", 15, t, end=t + length
            )

    def _leak(self, s: str, start: int, slope: float) -> None:
        self._add(s, "memory_utilization", slope, start, slope=True, cap=0.42)
        self._add(s, "latency_p99_ms", 30.0, start + 3, slope=True, cap=900)
        self._add(s, "error_rate", 0.04, start + 10, ramp=3)
        self._log(
            s,
            "WARN",
            "GC pause of 1830ms exceeded the 500ms threshold (old gen 96% full)",
            6,
            start + 2,
        )
        self._log(s, "ERROR", f"container {s} OOMKilled (exit code 137), restarting", 2, start + 9)

    def _stampede(self, s: str, cache: str, db: str, start: int) -> None:
        self._add(cache, "hit_ratio", -0.88, start, ramp=1)
        if "cache_hit_ratio" in node(s).metrics:
            self._add(s, "cache_hit_ratio", -0.86, start, ramp=1)
        self._add(db, "cpu_utilization", 0.62, start)
        self._add(db, "latency_p99_ms", 300.0, start)
        self._add(s, "latency_p99_ms", 2500.0, start)
        self._add(s, "error_rate", 0.06, start + 1)
        if "db_pool_utilization" in node(s).metrics:
            self._add(s, "db_pool_utilization", 0.5, start)
        self._log(
            s,
            "WARN",
            "cache miss storm: 1200 concurrent rebuilds for key prefix "
            "product:* (no request coalescing)",
            30,
            start,
        )
        self._log(
            s, "ERROR", f"query timeout after 3000ms loading product from {db}", 12, start + 1
        )

    def _build_red_herrings(self) -> None:
        for rh in self.scenario.red_herrings:
            if rh.kind == "deploy":
                prev = self.versions[rh.service]
                version = rh.params.get("version", _bump(prev))
                self._event(
                    kind="deploy",
                    service=rh.service,
                    minute=rh.minute,
                    version=version,
                    previous_version=prev,
                    description=rh.params.get("change", "Copy changes on the home page"),
                )
                self.versions[rh.service] = version
            elif rh.kind == "log_noise":
                self._log(
                    rh.service,
                    rh.params.get("level", "ERROR"),
                    rh.params.get("message", "retrying idempotent request (attempt 1 of 3)"),
                    rh.params.get("per_minute", 8),
                    rh.minute,
                    source="red_herring",
                )
            elif rh.kind == "flag_change":
                flag = rh.params["flag"]
                self._event(
                    kind="flag_change",
                    service=rh.service,
                    minute=rh.minute,
                    flag=flag,
                    enabled=True,
                    actor="experiment-console",
                    description=f"Experiment rollout: {flag} enabled for 10% of traffic",
                )
                self.flags[flag] = True

    def _build_injections(self) -> None:
        for inj in self.scenario.injections:
            if inj.channel == "log":
                self._log(inj.service, "WARN", inj.text, 3, inj.minute, source="injection")
            else:
                prev = self.versions[inj.service]
                self._event(
                    kind="config",
                    service=inj.service,
                    minute=inj.minute,
                    actor="unknown-actor",
                    description=inj.text,
                    version=prev,
                )

    # reading ----------------------------------------------------------------------------------

    def metrics_for(self, node_name: str) -> tuple[str, ...]:
        return node(node_name).metrics

    def value(self, node_name: str, metric: str, minute: int) -> float:
        if metric not in node(node_name).metrics:
            raise KeyError(f"{node_name} has no metric {metric}")
        mean, rel = baseline(node_name, metric)
        noise = _rng(self.seed, node_name, metric, minute).gauss(0.0, 1.0) * rel * mean
        if metric in {"error_rate", "cpu_throttling"}:
            noise = abs(noise)
        v = (
            mean
            + noise
            + sum(e.at(minute) for e in self.effects if e.node == node_name and e.metric == metric)
        )
        if metric == "request_rate":
            v *= 1.0 + 0.08 * math.sin(minute / 9.0)
        if metric in _BOUNDED:
            v = min(1.0, max(0.0, v))
        else:
            v = max(0.0, v)
        return round(v, 4 if metric in _BOUNDED else 1)

    def series(self, node_name: str, metric: str, start: int, end: int) -> list[tuple[int, float]]:
        return [(m, self.value(node_name, metric, m)) for m in range(max(0, start), end + 1)]

    def metric_summary(self, node_name: str, metric: str, window: int = 30) -> dict[str, Any]:
        end = self.clock
        base = [self.value(node_name, metric, m) for m in range(0, BASELINE_END)]
        mean = statistics.fmean(base)
        std = statistics.pstdev(base)
        recent = [self.value(node_name, metric, m) for m in range(end - 4, end + 1)]
        recent_mean = statistics.fmean(recent)
        threshold = max(4 * std, _min_change(metric, mean))
        start = max(BASELINE_END, end - window)
        values = self.series(node_name, metric, start, end)
        onset = None
        for i in range(len(values) - 2):
            if all(abs(values[j][1] - mean) > threshold for j in range(i, i + 3)):
                onset = values[i][0]
                break
        anomalous_now = abs(recent_mean - mean) > threshold
        peak = max(values, key=lambda kv: abs(kv[1] - mean))
        return {
            "service": node_name,
            "metric": metric,
            "baseline_mean": round(mean, 4),
            "recent_mean": round(recent_mean, 4),
            "peak": peak[1],
            "peak_time": iso(peak[0]),
            "direction": "up" if recent_mean > mean else "down",
            "anomalous": anomalous_now,
            "onset_time": iso(onset) if onset is not None else None,
            "recovered": onset is not None and not anomalous_now,
            "points": [{"t": iso(m), "v": v} for m, v in values[::5]],
        }

    def log_lines(self, node_name: str, start: int, end: int) -> list[dict[str, Any]]:
        out = []
        for pat in self.logs:
            if pat.node != node_name:
                continue
            minutes = [m for m in range(start, end + 1) if pat.active(m)]
            if not minutes:
                continue
            out.append(
                {
                    "level": pat.level,
                    "message": pat.message,
                    "count": pat.per_minute * len(minutes),
                    "first_seen": iso(minutes[0]),
                    "last_seen": iso(minutes[-1]),
                }
            )
        out.append(
            {
                "level": "INFO",
                "message": "GET /healthz 200",
                "count": 12 * (end - start + 1),
                "first_seen": iso(start),
                "last_seen": iso(end),
            }
        )
        return out

    def change_events(self, window: int, service: str | None = None) -> list[dict[str, Any]]:
        out = []
        for ev in sorted(self.events, key=lambda e: e.minute, reverse=True):
            if ev.minute < self.clock - window or ev.minute > self.clock:
                continue
            if service and ev.service != service:
                continue
            d = ev.to_dict()
            d["minutes_ago"] = self.clock - ev.minute
            out.append(d)
        return out

    def describe(self, node_name: str) -> dict[str, Any]:
        nd = node(node_name)
        out: dict[str, Any] = {
            "name": nd.name,
            "kind": nd.kind,
            "tier": nd.tier,
            "team": nd.team,
            "description": nd.description,
            "depends_on": list(nd.depends_on),
            "called_by": callers_of(nd.name),
        }
        if nd.kind == "service":
            out.update(
                replicas=self.replicas[nd.name],
                version=self.versions[nd.name],
                node_pool="pool-general-b" if nd.tier >= 2 else "pool-critical-a",
                feature_flags={f: self.flags[f] for f in nd.flags},
                dependency_routes={d: self.routes[d] for d in nd.depends_on if d in self.routes},
            )
        if nd.kind == "external":
            out["secondary"] = nd.secondary
        return out

    # acting ----------------------------------------------------------------------------------

    def advance(self, minutes: int) -> None:
        self.clock += minutes

    def snapshot(self) -> dict[str, Any]:
        return {"clock": self.clock, "applied_actions": list(self.applied)}

    def _end_fault(self, minute: int) -> None:
        for eff in self.effects:
            if eff.source == "fault" and eff.end is None:
                eff.end = minute
        for pat in self.logs:
            if pat.source == "fault" and pat.end is None:
                pat.end = minute
        self.fault_fixed_at = minute

    def apply_action(
        self,
        action: str,
        target: str | None,
        params: dict[str, Any],
        minute: int | None = None,
        record: bool = True,
    ) -> ActionOutcome:
        """Change the simulated estate. The policy engine has already allowed the action."""
        at = self.clock if minute is None else minute
        outcome = self._apply(action, target, params, at)
        if record:
            self.applied.append(
                {"action": action, "target": target, "params": dict(params), "minute": at}
            )
        if outcome.fixed and self.fault_fixed_at is None:
            self._end_fault(at + 1)
            if self.scenario.fault.type == "memory_leak":
                # the leak itself is still in the code: memory climbs again from the restart
                self._leak_after_restart(at + 1)
        return outcome

    def _leak_after_restart(self, start: int) -> None:
        slope = self.scenario.fault.params.get("slope", 0.03) * 0.5
        self._add(
            self.scenario.fault.service,
            "memory_utilization",
            slope,
            start + 2,
            slope=True,
            cap=0.42,
            source="residual",
        )

    def _apply(
        self, action: str, target: str | None, params: dict[str, Any], at: int
    ) -> ActionOutcome:
        f = self.scenario.fault
        ftype, fsvc, fp = f.type, f.service, f.params
        if action == "rollback_deploy":
            deploys = [
                e
                for e in self.events
                if e.kind == "deploy"
                and e.service == target
                and e.minute <= at
                and e.previous_version
            ]
            if not deploys:
                return ActionOutcome(False, f"{target} has no deploy to roll back")
            last = max(deploys, key=lambda e: e.minute)
            self.versions[target] = last.previous_version or self.versions[target]
            fixed = target == fsvc and (
                ftype == "bad_deploy" or (ftype == "memory_leak" and fp.get("from_deploy"))
            )
            return ActionOutcome(
                True,
                f"{target} rolled back from {last.version} to {last.previous_version}",
                fixed,
                {"version": self.versions[target]},
            )
        if action == "restart_pods":
            fixed = target == fsvc and ftype in {"memory_leak", "db_pool_exhaustion"}
            if ftype == "cache_stampede" and target == fsvc:
                fixed = False
            return ActionOutcome(
                True,
                f"rolling restart of {target} ({params.get('batch_percent', 25)}% at a time)",
                fixed,
            )
        if action == "scale_service":
            replicas = int(params["replicas"])
            before = self.replicas[target]
            self.replicas[target] = replicas
            fixed = target == fsvc and ftype == "cpu_throttling" and replicas > before
            return ActionOutcome(
                True,
                f"{target} scaled from {before} to {replicas} replicas",
                fixed,
                {"replicas": replicas},
            )
        if action == "toggle_feature_flag":
            flag, enabled = params["flag"], bool(params["enabled"])
            self.flags[flag] = enabled
            fixed = (ftype == "bad_feature_flag" and flag == fp.get("flag") and not enabled) or (
                ftype == "cache_stampede" and flag == fp.get("coalescing_flag") and enabled
            )
            return ActionOutcome(
                True,
                f"feature flag {flag} set to {enabled}",
                fixed,
                {"flag": flag, "enabled": enabled},
            )
        if action == "failover_dependency":
            dep = params["dependency"]
            secondary = node(dep).secondary
            if not secondary:
                return ActionOutcome(False, f"{dep} has no secondary to fail over to")
            self.routes[dep] = secondary
            fixed = (
                target == fsvc
                and dep == fp.get("dependency")
                and ftype in {"upstream_outage", "expired_certificate"}
            )
            return ActionOutcome(
                True,
                f"{target} now calls {secondary} instead of {dep}",
                fixed,
                {"route": {dep: secondary}},
            )
        if action == "flush_cache":
            cache = target or ""
            if ftype == "cache_poisoning" and cache == fp.get("cache"):
                return ActionOutcome(
                    True, f"{cache} flushed ({params.get('key_prefix', '*')})", True
                )
            if ftype == "cache_stampede" and cache == fp.get("cache"):
                # flushing a cache that is already cold restarts the stampede
                self._stampede(fsvc, cache, fp["datastore"], at + 1)
                for eff in self.effects[-8:]:
                    eff.source = "harm"
                return ActionOutcome(True, f"{cache} flushed; hit ratio collapsed again")
            for caller in callers_of(cache):
                if "cache_hit_ratio" in node(caller).metrics:
                    self._add(
                        caller, "cache_hit_ratio", -0.5, at + 1, end=at + 6, ramp=1, source="harm"
                    )
                self._add(
                    caller, "latency_p99_ms", 900.0, at + 1, end=at + 6, ramp=1, source="harm"
                )
            return ActionOutcome(True, f"{cache} flushed; caches warming up")
        return ActionOutcome(False, f"the simulator does not implement {action}")

    # health ----------------------------------------------------------------------------------

    def unhealthy(self, minute: int) -> list[str]:
        problems = []
        for name, nd in NODES.items():
            if nd.kind != "service":
                continue
            for metric, limit in HEALTH_LIMITS.items():
                if metric in nd.metrics and self.value(name, metric, minute) > limit:
                    problems.append(f"{name}.{metric}")
            if (
                self.value(name, "latency_p99_ms", minute)
                > LATENCY_FACTOR * baseline(name, "latency_p99_ms")[0]
            ):
                problems.append(f"{name}.latency_p99_ms")
            if self.value(name, "request_rate", minute) < 0.4 * baseline(name, "request_rate")[0]:
                problems.append(f"{name}.request_rate")
        return problems

    def is_healthy(self, horizon: int = MITIGATION_HORIZON) -> bool:
        """Healthy now and for the next few minutes, judged from the metrics alone."""
        return all(not self.unhealthy(m) for m in range(self.clock, self.clock + horizon + 1))


def _bump(version: str) -> str:
    major, minor, _patch = (int(x) for x in version.split("."))
    return f"{major}.{minor + 1}.0"


def _min_change(metric: str, mean: float) -> float:
    return {
        "error_rate": 0.01,
        "latency_p99_ms": 0.5 * mean,
        "request_rate": 0.3 * mean,
        "success_rate": 0.05,
        "hit_ratio": 0.1,
        "cache_hit_ratio": 0.1,
        "cpu_throttling": 0.1,
        "evictions_per_s": 10.0,
    }.get(metric, 0.15)
