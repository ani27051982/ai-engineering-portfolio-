# Loaders for the shared configuration files (price table, evaluator rules, alert rules, gate
# thresholds, stand-in variants, demo scenario, offline dataset). Every file is validated when it
# is loaded, so a typo fails at start-up with the file and field named, not halfway through a run.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path
from typing import Any

import yaml

from llmobs.util import parse_window


class ConfigError(ValueError):
    """A shared configuration file is missing a field or has a bad value."""


def _yaml(path: Path) -> dict[str, Any]:
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ConfigError(f"{path}: file not found") from exc
    if not isinstance(data, dict):
        raise ConfigError(f"{path}: expected a mapping at the top level")
    return data


# ---------------------------------------------------------------- prices

_EIGHT = Decimal("0.00000001")
_MILLION = Decimal(1_000_000)


@dataclass(frozen=True)
class PriceTable:
    """USD per 1M input and output tokens per model id; Decimal so both languages agree to the cent."""

    models: dict[str, tuple[Decimal, Decimal]]

    @classmethod
    def load(cls, path: Path) -> PriceTable:
        raw = _yaml(path).get("models") or {}
        models: dict[str, tuple[Decimal, Decimal]] = {}
        for model, price in raw.items():
            try:
                models[str(model)] = (Decimal(str(price["input"])), Decimal(str(price["output"])))
            except (KeyError, TypeError) as exc:
                raise ConfigError(f"{path}: model {model} needs input and output prices") from exc
        return cls(models)

    def cost(self, model: str | None, input_tokens: int | None, output_tokens: int | None) -> Decimal | None:
        """Cost in USD rounded half-even to 8 places, or None for an unknown model (never a silent 0)."""
        if model is None or model not in self.models:
            return None
        price_in, price_out = self.models[model]
        total = Decimal(input_tokens or 0) * price_in / _MILLION + Decimal(output_tokens or 0) * price_out / _MILLION
        return total.quantize(_EIGHT, rounding=ROUND_HALF_EVEN)


# ---------------------------------------------------------------- evaluators


@dataclass(frozen=True)
class RouteConfig:
    name: str
    sample_rate: float
    evaluators: tuple[str, ...]
    latency_slo_ms: float | None = None
    forbidden_patterns: tuple[tuple[str, re.Pattern[str]], ...] = ()
    output_schema: dict[str, Any] | None = None
    groundedness_min: float | None = None
    judge_rubric: str | None = None


EVALUATOR_NAMES = (
    "json_schema",
    "forbidden_content",
    "pii_leak",
    "refusal",
    "groundedness",
    "latency_slo",
    "llm_judge",
    "reference_match",
)


@dataclass(frozen=True)
class EvaluatorConfig:
    default_sample_rate: float
    default_evaluators: tuple[str, ...]
    routes: dict[str, RouteConfig]
    refusal_phrases: tuple[str, ...]
    stopwords: frozenset[str]
    judge_pass_score: int
    raw: dict[str, Any] = field(repr=False, default_factory=dict)

    @classmethod
    def load(cls, path: Path) -> EvaluatorConfig:
        data = _yaml(path)
        routes = {}
        for name, r in (data.get("routes") or {}).items():
            evaluators = tuple(r.get("evaluators") or ())
            unknown = [e for e in evaluators if e not in EVALUATOR_NAMES]
            if unknown:
                raise ConfigError(f"{path}: route {name} names unknown evaluators {unknown}")
            patterns = []
            for p in r.get("forbidden_patterns") or ():
                try:
                    patterns.append((p["name"], re.compile(p["regex"])))
                except (KeyError, re.error) as exc:
                    raise ConfigError(f"{path}: route {name} has a bad forbidden pattern: {exc}") from exc
            if "llm_judge" in evaluators and not r.get("judge_rubric"):
                raise ConfigError(f"{path}: route {name} uses llm_judge but has no judge_rubric")
            routes[name] = RouteConfig(
                name=name,
                sample_rate=float(r.get("sample_rate", data.get("default_sample_rate", 0.0))),
                evaluators=evaluators,
                latency_slo_ms=float(r["latency_slo_ms"]) if r.get("latency_slo_ms") is not None else None,
                forbidden_patterns=tuple(patterns),
                output_schema=r.get("output_schema"),
                groundedness_min=float(r["groundedness_min"]) if r.get("groundedness_min") is not None else None,
                judge_rubric=r.get("judge_rubric"),
            )
        return cls(
            default_sample_rate=float(data.get("default_sample_rate", 0.0)),
            default_evaluators=tuple(data.get("default_evaluators") or ()),
            routes=routes,
            refusal_phrases=tuple(str(p).lower() for p in data.get("refusal_phrases") or ()),
            stopwords=frozenset(str(w).lower() for w in data.get("stopwords") or ()),
            judge_pass_score=int(data.get("judge_pass_score", 4)),
            raw=data,
        )

    def route(self, name: str | None) -> RouteConfig:
        if name in self.routes:
            return self.routes[name]  # type: ignore[index]
        return RouteConfig(name=name or "(none)", sample_rate=self.default_sample_rate, evaluators=self.default_evaluators)


# ---------------------------------------------------------------- alert rules

ALERT_TYPES = ("latency_p95", "error_rate", "daily_cost", "eval_pass_rate_drop", "pii_leak_count")


@dataclass(frozen=True)
class AlertRule:
    name: str
    type: str
    severity: str
    summary: str
    for_s: int
    window_s: int | None
    threshold: float
    min_count: int
    app: str | None = None
    route: str | None = None
    model: str | None = None
    evaluator: str | None = None
    baseline_window_s: int | None = None

    @property
    def labels(self) -> dict[str, str]:
        out = {}
        for key in ("app", "route", "model", "evaluator"):
            value = getattr(self, key)
            if value:
                out[key] = value
        return out


@dataclass(frozen=True)
class AlertConfig:
    evaluation_interval_s: int
    rules: tuple[AlertRule, ...]

    @classmethod
    def load(cls, path: Path) -> AlertConfig:
        data = _yaml(path)
        rules = []
        seen = set()
        for r in data.get("rules") or ():
            name, kind = r.get("name"), r.get("type")
            if not name or kind not in ALERT_TYPES:
                raise ConfigError(f"{path}: rule {name!r} needs a name and a type in {ALERT_TYPES}")
            if name in seen:
                raise ConfigError(f"{path}: duplicate rule name {name}")
            seen.add(name)
            threshold_key = {
                "latency_p95": "threshold_ms",
                "error_rate": "threshold",
                "daily_cost": "budget_usd",
                "eval_pass_rate_drop": "max_drop",
                "pii_leak_count": "threshold",
            }[kind]
            if threshold_key not in r:
                raise ConfigError(f"{path}: rule {name} ({kind}) needs {threshold_key}")
            if kind != "daily_cost" and "window" not in r:
                raise ConfigError(f"{path}: rule {name} needs a window")
            if kind == "eval_pass_rate_drop" and not (r.get("evaluator") and r.get("baseline_window")):
                raise ConfigError(f"{path}: rule {name} needs evaluator and baseline_window")
            try:
                rules.append(
                    AlertRule(
                        name=name,
                        type=kind,
                        severity=r.get("severity", "warning"),
                        summary=r.get("summary", name),
                        for_s=int(parse_window(r.get("for", "0m")).total_seconds()),
                        window_s=int(parse_window(r["window"]).total_seconds()) if "window" in r else None,
                        threshold=float(r[threshold_key]),
                        min_count=int(r.get("min_requests", r.get("min_samples", 1))),
                        app=r.get("app"),
                        route=r.get("route"),
                        model=r.get("model"),
                        evaluator=r.get("evaluator"),
                        baseline_window_s=int(parse_window(r["baseline_window"]).total_seconds())
                        if r.get("baseline_window")
                        else None,
                    )
                )
            except ValueError as exc:
                raise ConfigError(f"{path}: rule {name}: {exc}") from exc
        return cls(int(data.get("evaluation_interval_s", 60)), tuple(rules))


# ---------------------------------------------------------------- gate


@dataclass(frozen=True)
class GateConfig:
    max_pass_rate_drop: float
    max_evaluator_drop: float
    max_cost_increase: float
    max_p95_latency_increase: float

    @classmethod
    def load(cls, path: Path) -> GateConfig:
        data = _yaml(path)
        try:
            return cls(
                *(
                    float(data[k])
                    for k in ("max_pass_rate_drop", "max_evaluator_drop", "max_cost_increase", "max_p95_latency_increase")
                )
            )
        except KeyError as exc:
            raise ConfigError(f"{path}: missing {exc}") from exc


# ---------------------------------------------------------------- variants, dataset, scenario


@dataclass(frozen=True)
class Variant:
    name: str
    model: str
    description: str
    base_ms: float
    per_output_token_ms: float
    jitter_ms: float
    weaknesses: tuple[dict[str, Any], ...]


@dataclass(frozen=True)
class VariantsConfig:
    system: str
    prompt_templates: dict[str, str]
    claim: str
    phone_sentence: str
    variants: dict[str, Variant]

    @classmethod
    def load(cls, path: Path) -> VariantsConfig:
        data = _yaml(path)
        variants = {}
        for name, v in (data.get("variants") or {}).items():
            lat = v.get("latency") or {}
            variants[name] = Variant(
                name,
                v["model"],
                v.get("description", ""),
                float(lat.get("base_ms", 0)),
                float(lat.get("per_output_token_ms", 0)),
                float(lat.get("jitter_ms", 0)),
                tuple(v.get("weaknesses") or ()),
            )
        return cls(
            data.get("system", "standin"),
            dict(data["prompt_templates"]),
            data.get("claim", ""),
            data.get("phone_sentence", ""),
            variants,
        )

    def variant(self, name: str) -> Variant:
        if name not in self.variants:
            raise ConfigError(f"unknown variant {name!r}; known: {', '.join(sorted(self.variants))}")
        return self.variants[name]


@dataclass(frozen=True)
class DatasetItem:
    id: str
    route: str
    input: str
    reference: str
    expected: dict[str, Any]
    context: tuple[str, ...] = ()
    tool_name: str | None = None
    tool_result: str | None = None


def load_dataset(path: Path) -> list[DatasetItem]:
    items = []
    ids = set()
    for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if not line.strip():
            continue
        try:
            d = json.loads(line)
            tool = d.get("tool") or {}
            item = DatasetItem(
                d["id"],
                d["route"],
                d["input"],
                d["reference"],
                dict(d.get("expected") or {}),
                tuple(d.get("context") or ()),
                tool.get("name"),
                tool.get("result"),
            )
        except (json.JSONDecodeError, KeyError, TypeError) as exc:
            raise ConfigError(f"{path}:{lineno}: bad dataset line: {exc}") from exc
        if item.id in ids:
            raise ConfigError(f"{path}:{lineno}: duplicate item id {item.id}")
        ids.add(item.id)
        items.append(item)
    return items


@dataclass(frozen=True)
class Scenario:
    name: str
    day: str
    requests: int
    users: int
    traffic: tuple[dict[str, Any], ...]
    incidents: tuple[dict[str, Any], ...]

    @classmethod
    def load(cls, path: Path) -> Scenario:
        d = _yaml(path)
        return cls(
            d["name"], str(d["day"]), int(d["requests"]), int(d["users"]), tuple(d["traffic"]), tuple(d.get("incidents") or ())
        )


@dataclass(frozen=True)
class SharedConfig:
    """Everything the services read from the shared files, loaded once."""

    prices: PriceTable
    evaluators: EvaluatorConfig
    alerts: AlertConfig
    gate: GateConfig
    variants: VariantsConfig
    span_schema: dict[str, Any]

    @classmethod
    def load(cls, paths: Any) -> SharedConfig:
        return cls(
            PriceTable.load(paths.prices),
            EvaluatorConfig.load(paths.evaluators),
            AlertConfig.load(paths.alert_rules),
            GateConfig.load(paths.gate),
            VariantsConfig.load(paths.variants),
            json.loads(paths.span_schema.read_text(encoding="utf-8")),
        )
