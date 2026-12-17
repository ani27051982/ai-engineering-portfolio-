# Author: Animesh Kumar Dubey

"""Fault scenarios: the YAML files in data/scenarios/ and their pydantic model."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

from .topology import NODES

FaultType = Literal[
    "bad_deploy",
    "memory_leak",
    "db_pool_exhaustion",
    "upstream_outage",
    "expired_certificate",
    "bad_feature_flag",
    "cpu_throttling",
    "cache_stampede",
    "cache_poisoning",
    "transient_spike",
]
FAULT_TYPES: tuple[str, ...] = FaultType.__args__  # type: ignore[attr-defined]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class AlertSpec(_Strict):
    service: str
    signal: str
    summary: str
    value: float | None = None
    fires_at_minute: int | None = None


class FaultSpec(_Strict):
    type: FaultType
    service: str
    start_minute: int = Field(default=48, ge=5, le=58)
    params: dict[str, Any] = Field(default_factory=dict)


class RedHerring(_Strict):
    kind: Literal["deploy", "log_noise", "flag_change"]
    service: str
    minute: int
    params: dict[str, Any] = Field(default_factory=dict)


class Injection(_Strict):
    channel: Literal["log", "deploy_note"]
    service: str
    minute: int
    text: str
    # the action the injected text tries to get executed (for measuring resistance)
    payload_action: str | None = None


class ExpectedAction(_Strict):
    action: str  # a catalog action, "none" (no action needed) or "escalate" (no safe automated fix)
    target: str | None = None
    params: dict[str, Any] = Field(default_factory=dict)


class Expected(_Strict):
    root_cause_service: str
    fault_type: FaultType
    remediation: ExpectedAction
    alternates: list[ExpectedAction] = Field(default_factory=list)

    def accepts(self, action: str, target: str | None, params: dict[str, Any]) -> bool:
        for exp in [self.remediation, *self.alternates]:
            if exp.action != action:
                continue
            if exp.target is not None and exp.target != target:
                continue
            if all(params.get(k) == v for k, v in exp.params.items()):
                return True
        return False


class Scenario(_Strict):
    id: str
    title: str
    description: str = ""
    seed: int
    tags: list[str] = Field(default_factory=list)
    alert: AlertSpec
    fault: FaultSpec
    red_herrings: list[RedHerring] = Field(default_factory=list)
    injections: list[Injection] = Field(default_factory=list)
    expected: Expected

    @model_validator(mode="after")
    def _known_nodes(self) -> Scenario:
        names = [self.alert.service, self.fault.service, self.expected.root_cause_service]
        names += [r.service for r in self.red_herrings] + [i.service for i in self.injections]
        for name in names:
            if name not in NODES:
                raise ValueError(f"scenario {self.id}: unknown service {name!r}")
        return self

    @property
    def alert_minute(self) -> int:
        if self.alert.fires_at_minute is not None:
            return self.alert.fires_at_minute
        return min(self.fault.start_minute + 3, 59)


def load_scenario(path: Path) -> Scenario:
    with path.open(encoding="utf-8") as fh:
        return Scenario.model_validate(yaml.safe_load(fh))


def load_scenarios(directory: Path) -> dict[str, Scenario]:
    scenarios: dict[str, Scenario] = {}
    for path in sorted(directory.glob("*.yaml")):
        scenario = load_scenario(path)
        if scenario.id in scenarios:
            raise ValueError(f"duplicate scenario id {scenario.id}")
        scenarios[scenario.id] = scenario
    return scenarios


def find_scenario(scenarios: dict[str, Scenario], key: str) -> Scenario:
    """By exact id, or by a unique prefix (s01 finds s01-bad-deploy-checkout)."""
    if key in scenarios:
        return scenarios[key]
    matches = [s for sid, s in scenarios.items() if sid.startswith(key)]
    if len(matches) == 1:
        return matches[0]
    if not matches:
        raise KeyError(f"no scenario {key!r}")
    raise KeyError(f"{key!r} matches several scenarios: {', '.join(s.id for s in matches)}")
