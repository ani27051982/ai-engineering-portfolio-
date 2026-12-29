# Loaders for the shared configuration files (price table, evaluator rules, alert rules, gate
# thresholds, stand-in variants, demo scenario, offline dataset). Every file is validated when it
# is loaded, so a typo fails at start-up with the file and field named, not halfway through a run.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import math
import re
from collections.abc import Collection
from dataclasses import dataclass, field
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path
from typing import Any

import yaml
from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

from llmobs.util import parse_window


class ConfigError(ValueError):
    """A shared configuration file is missing a field or has a bad value."""


def _yaml(path: Path) -> dict[str, Any]:
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ConfigError(f"{path}: file not found") from exc
    except (OSError, UnicodeDecodeError, yaml.YAMLError) as exc:
        raise ConfigError(f"{path}: cannot be read as YAML: {exc}") from exc
    if not isinstance(data, dict):
        raise ConfigError(f"{path}: expected a mapping at the top level")
    return data


def _check_keys(where: str, data: Any, required: Collection[str], optional: Collection[str] = ()) -> None:
    """A mapping with every required key and no unknown one: a misspelt key must not become a default."""
    if not isinstance(data, dict):
        raise ConfigError(f"{where}: expected a mapping")
    missing = [k for k in required if data.get(k) is None]
    if missing:
        raise ConfigError(f"{where}: missing {', '.join(missing)}")
    unknown = sorted(str(k) for k in set(data) - set(required) - set(optional))
    if unknown:
        raise ConfigError(f"{where}: unknown {', '.join(unknown)}")


def _number(where: str, data: dict[str, Any], key: str, default: float | None = None, most: float = math.inf) -> float:
    """data[key] (or the default) as a finite number from 0 to `most`."""
    value = data.get(key, default)
    if isinstance(value, bool) or not isinstance(value, int | float) or not 0 <= value <= most or math.isinf(value):
        limit = "a number of at least 0" if most == math.inf else f"a number from 0 to {most:g}"
        raise ConfigError(f"{where}: {key} must be {limit}, got {value!r}")
    return float(value)


def _regex(where: str, pattern: Any) -> re.Pattern[str]:
    try:
        return re.compile(pattern)
    except (re.error, TypeError) as exc:
        raise ConfigError(f"{where}: bad regular expression: {exc}") from exc


def _strings(where: str, data: dict[str, Any], key: str) -> tuple[str, ...]:
    value = data.get(key)
    if value is None:
        return ()
    if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
        raise ConfigError(f"{where}: {key} must be a list of texts")
    return tuple(value)


# ---------------------------------------------------------------- prices

_EIGHT = Decimal("0.00000001")
_MILLION = Decimal(1_000_000)


@dataclass(frozen=True)
class PriceTable:
    """USD per 1M input and output tokens per model id; Decimal so both languages agree to the cent."""

    models: dict[str, tuple[Decimal, Decimal]]

    @classmethod
    def load(cls, path: Path) -> PriceTable:
        data = _yaml(path)
        _check_keys(str(path), data, ("models",), ("currency", "unit"))
        if not isinstance(data["models"], dict):
            raise ConfigError(f"{path}: models must be a mapping")
        models: dict[str, tuple[Decimal, Decimal]] = {}
        for model, price in data["models"].items():
            where = f"{path}: model {model}"
            _check_keys(where, price, ("input", "output"))
            _number(where, price, "input")
            _number(where, price, "output")
            models[str(model)] = (Decimal(str(price["input"])), Decimal(str(price["output"])))
        return cls(models)

    def cost(self, model: str | None, input_tokens: int | None, output_tokens: int | None) -> Decimal | None:
        """Cost in USD rounded half-even to 8 places, or None for an unknown model (never a silent 0)."""
        if model is None or model not in self.models:
            return None
        price_in, price_out = self.models[model]
        total = Decimal(input_tokens or 0) * price_in / _MILLION + Decimal(output_tokens or 0) * price_out / _MILLION
        return total.quantize(_EIGHT, rounding=ROUND_HALF_EVEN)

    def cost_of_call(self, attributes: dict[str, Any]) -> Decimal | None:
        """Cost of an llm span by its response model or else the requested one: providers answer with a
        dated name (gpt-4o-mini-2024-07-18) that is rarely in the table."""
        tokens = [attributes.get(f"gen_ai.usage.{side}_tokens") for side in ("input", "output")]
        cost = self.cost(attributes.get("gen_ai.response.model"), *tokens)
        return cost if cost is not None else self.cost(attributes.get("gen_ai.request.model"), *tokens)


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


# The setting a route must carry for each evaluator that reads one. An evaluator without its setting
# would be skipped or pass everything, so the route is refused instead.
EVALUATOR_SETTINGS = {
    "json_schema": "output_schema",
    "forbidden_content": "forbidden_patterns",
    "groundedness": "groundedness_min",
    "latency_slo": "latency_slo_ms",
    "llm_judge": "judge_rubric",
}
PII_KINDS = ("card", "email", "phone")


def _evaluators(where: str, data: dict[str, Any], key: str) -> tuple[str, ...]:
    names = _strings(where, data, key)
    unknown = [e for e in names if e not in EVALUATOR_NAMES]
    if unknown:
        raise ConfigError(f"{where}: {key} names unknown evaluators {unknown}")
    if "reference_match" in names:
        raise ConfigError(f"{where}: {key} names reference_match, which only offline runs use")
    return names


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
        if not isinstance(data.get("routes"), dict):
            raise ConfigError(f"{path}: routes must be a mapping")
        routes = {str(name): cls._route(f"{path}: route {name}", str(name), r) for name, r in data["routes"].items()}
        _check_keys(
            str(path),
            data,
            ("routes", "pii_patterns", "refusal_phrases", "stopwords", "judge_pass_score"),
            ("version", "default_sample_rate", "default_evaluators"),
        )
        default_rate = _number(str(path), data, "default_sample_rate", 0.0, most=1)
        default_evaluators = _evaluators(str(path), data, "default_evaluators")
        needs_route = [e for e in default_evaluators if e in EVALUATOR_SETTINGS]
        if needs_route:
            raise ConfigError(f"{path}: default_evaluators names {needs_route}, which need the settings of a route")
        _check_keys(f"{path}: pii_patterns", data["pii_patterns"], PII_KINDS)
        for kind in PII_KINDS:
            _regex(f"{path}: pii_patterns: {kind}", data["pii_patterns"][kind])
        pass_score = data["judge_pass_score"]
        if isinstance(pass_score, bool) or pass_score not in (1, 2, 3, 4, 5):
            raise ConfigError(f"{path}: judge_pass_score must be a whole number from 1 to 5, got {pass_score!r}")
        return cls(
            default_sample_rate=default_rate,
            default_evaluators=default_evaluators,
            routes=routes,
            refusal_phrases=tuple(p.lower() for p in _strings(str(path), data, "refusal_phrases")),
            stopwords=frozenset(w.lower() for w in _strings(str(path), data, "stopwords")),
            judge_pass_score=int(pass_score),
            raw=data,
        )

    @staticmethod
    def _route(where: str, name: str, r: Any) -> RouteConfig:
        evaluators = _evaluators(where, r, "evaluators") if isinstance(r, dict) else ()
        _check_keys(where, r, ("sample_rate", "evaluators"), EVALUATOR_SETTINGS.values())
        for evaluator in evaluators:
            setting = EVALUATOR_SETTINGS.get(evaluator)
            if setting and not r.get(setting) and r.get(setting) != 0:
                raise ConfigError(f"{where}: uses {evaluator} but has no {setting}")
        patterns = []
        for i, p in enumerate(r.get("forbidden_patterns") or (), start=1):
            _check_keys(f"{where}: forbidden pattern {i}", p, ("name", "regex"))
            patterns.append((str(p["name"]), _regex(f"{where}: forbidden pattern {p['name']}", p["regex"])))
        output_schema = r.get("output_schema")
        if output_schema is not None:
            try:
                Draft202012Validator.check_schema(output_schema)
            except SchemaError as exc:
                raise ConfigError(f"{where}: output_schema is not a JSON Schema: {exc.message}") from exc
        return RouteConfig(
            name=name,
            sample_rate=_number(where, r, "sample_rate", most=1),
            evaluators=evaluators,
            latency_slo_ms=_number(where, r, "latency_slo_ms") if r.get("latency_slo_ms") is not None else None,
            forbidden_patterns=tuple(patterns),
            output_schema=output_schema,
            groundedness_min=_number(where, r, "groundedness_min", most=1) if r.get("groundedness_min") is not None else None,
            judge_rubric=str(r["judge_rubric"]) if r.get("judge_rubric") else None,
        )

    def route(self, name: str | None) -> RouteConfig:
        if name in self.routes:
            return self.routes[name]  # type: ignore[index]
        return RouteConfig(name=name or "(none)", sample_rate=self.default_sample_rate, evaluators=self.default_evaluators)


# ---------------------------------------------------------------- alert rules

SEVERITIES = ("info", "warning", "critical")  # as in schemas/alert.v1.schema.json
_SELECTORS = ("app", "route", "model")
# Per rule type: the threshold field, the other required fields and the optional ones.
_RULE_FIELDS: dict[str, tuple[str, tuple[str, ...], tuple[str, ...]]] = {
    "latency_p95": ("threshold_ms", ("window",), ("min_requests",)),
    "error_rate": ("threshold", ("window",), ("min_requests",)),
    "daily_cost": ("budget_usd", (), ()),
    "eval_pass_rate_drop": ("max_drop", ("window", "baseline_window", "evaluator"), ("min_samples",)),
    "pii_leak_count": ("threshold", ("window",), ()),
}
ALERT_TYPES = tuple(_RULE_FIELDS)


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
        _check_keys(str(path), data, ("rules",), ("version", "evaluation_interval_s"))
        if not isinstance(data["rules"], list):
            raise ConfigError(f"{path}: rules must be a list")
        interval = _number(str(path), data, "evaluation_interval_s", 60)
        if interval < 1:
            raise ConfigError(f"{path}: evaluation_interval_s must be at least 1, got {interval:g}")
        rules: list[AlertRule] = []
        for r in data["rules"]:
            rule = cls._rule(path, r)
            if any(rule.name == other.name for other in rules):
                raise ConfigError(f"{path}: duplicate rule name {rule.name}")
            rules.append(rule)
        return cls(int(interval), tuple(rules))

    @staticmethod
    def _rule(path: Path, r: Any) -> AlertRule:
        name, kind = (r.get("name"), r.get("type")) if isinstance(r, dict) else (None, None)
        if not name or kind not in ALERT_TYPES:
            raise ConfigError(f"{path}: rule {name!r} needs a name and a type in {ALERT_TYPES}")
        where = f"{path}: rule {name}"
        threshold_key, required, optional = _RULE_FIELDS[kind]
        _check_keys(
            where, r, ("name", "type", threshold_key, *required), ("for", "severity", "summary", *optional, *_SELECTORS)
        )
        severity = r.get("severity", "warning")
        if severity not in SEVERITIES:
            raise ConfigError(f"{where}: severity must be one of {', '.join(SEVERITIES)}, got {severity!r}")
        evaluator = r.get("evaluator")
        if evaluator is not None and evaluator not in EVALUATOR_NAMES:
            raise ConfigError(f"{where}: unknown evaluator {evaluator!r}")

        def seconds(key: str, least: int) -> int:
            try:
                value = int(parse_window(r[key]).total_seconds())
            except (ValueError, OverflowError) as exc:
                raise ConfigError(f"{where}: {key}: {exc}") from exc
            if value < least:
                raise ConfigError(f"{where}: {key} must be longer than 0")
            return value

        count_key = optional[0] if optional else None
        min_count = _number(where, r, count_key, 1) if count_key else 1
        return AlertRule(
            name=str(name),
            type=kind,
            severity=severity,
            summary=str(r.get("summary") or name),
            for_s=seconds("for", 0) if r.get("for") is not None else 0,
            window_s=seconds("window", 1) if "window" in required else None,
            threshold=_number(where, r, threshold_key),
            min_count=max(1, int(min_count)),
            **{key: str(r[key]) for key in _SELECTORS if r.get(key) is not None},
            evaluator=evaluator,
            baseline_window_s=seconds("baseline_window", 1) if "baseline_window" in required else None,
        )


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
        keys = ("max_pass_rate_drop", "max_evaluator_drop", "max_cost_increase", "max_p95_latency_increase")
        _check_keys(str(path), data, keys, ("version",))
        return cls(*(_number(str(path), data, k) for k in keys))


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
        _check_keys(
            str(path), data, ("prompt_templates", "variants"), ("version", "system", "claim", "phone_sentence")
        )
        variants = {}
        for name, v in data["variants"].items():
            _check_keys(f"{path}: variant {name}", v, ("model", "latency"), ("description", "weaknesses"))
            lat = v["latency"]
            _check_keys(f"{path}: variant {name}: latency", lat, ("base_ms", "per_output_token_ms", "jitter_ms"))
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
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise ConfigError(f"{path}: cannot be read: {exc}") from exc
    for lineno, line in enumerate(text.splitlines(), start=1):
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
        required = ("name", "day", "requests", "users", "traffic")
        _check_keys(str(path), d, required, ("version", "incidents"))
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
