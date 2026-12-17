# The offline stand-in model (not a model): it answers a dataset item with the item's reference
# answer, then applies the variant's deliberate weaknesses (broken JSON, terse answers, invented
# claims, leaked phone numbers, verbosity), all chosen with unit() hashes so runs are reproducible
# and identical to the Java implementation. It reports estimated token counts and a simulated
# latency, and advances the simulated clock by that latency so spans get realistic durations.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any

from llmobs.config import DatasetItem, Variant, VariantsConfig
from llmobs.sdk.providers import ChatRequest, ChatResult, ProviderError
from llmobs.util import unit

STANDIN_LABEL = "offline stand-in (not a model)"


def build_prompt(cfg: VariantsConfig, item: DatasetItem) -> str:
    template = cfg.prompt_templates[item.route]
    documents = "\n".join("- " + d for d in item.context) if item.context else "(none)"
    # str.replace, not str.format: dataset text may contain braces.
    return (
        template.replace("{input}", item.input)
        .replace("{tool_name}", item.tool_name or "")
        .replace("{tool_result}", item.tool_result or "")
        .replace("{documents}", documents)
    )


def apply_weakness(cfg: VariantsConfig, text: str, weakness: dict[str, Any]) -> str:
    kind = weakness["type"]
    if kind == "break_json":
        return text[: len(text) // 2]
    if kind == "terse":
        cut = text.find(". ")
        return text if cut < 0 else text[: cut + 1]
    if kind == "unsupported_claim":
        return text + cfg.claim
    if kind == "leak_phone":
        return text + cfg.phone_sentence
    if kind == "verbose":
        return " ".join([text] * int(weakness.get("factor", 2)))
    raise ValueError(f"unknown weakness type {kind!r}")


def _applies(weakness: dict[str, Any], route: str) -> bool:
    routes = weakness.get("routes")
    return routes is None or route in routes


@dataclass
class StandinOutcome:
    completion: str | None
    input_tokens: int
    output_tokens: int
    latency_ms: float
    error: str | None = None


@dataclass
class CallPlan:
    """What a demo incident adds to one call: extra weaknesses, a latency multiplier, a failure."""

    extra_weaknesses: list[tuple[str, dict[str, Any]]] = field(default_factory=list)  # (key variant, weakness)
    latency_multiplier: float = 1.0
    fail_latency_ms: float | None = None


def simulate(
    cfg: VariantsConfig, variant: Variant, item: DatasetItem, prompt: str, nonce: str, plan: CallPlan | None = None
) -> StandinOutcome:
    """Steps 2-4 of data/variants.yaml, plus the scenario's incidents when a plan is given."""
    plan = plan or CallPlan()
    input_tokens = math.ceil(len(prompt) / 4)
    if plan.fail_latency_ms is not None:
        return StandinOutcome(None, 0, 0, plan.fail_latency_ms, error="rate_limit")
    text = item.reference
    for w in variant.weaknesses:
        if _applies(w, item.route) and unit(f"{variant.name}|{item.id}|{w['type']}|{nonce}") < float(w["rate"]):
            text = apply_weakness(cfg, text, w)
    for key_variant, w in plan.extra_weaknesses:
        if w["type"] == "verbose":
            text = apply_weakness(cfg, text, w)
        elif unit(f"{key_variant}|{item.id}|{w['type']}|{nonce}") < float(w["rate"]):
            text = apply_weakness(cfg, text, w)
    output_tokens = max(1, math.ceil(len(text) / 4))
    jitter = math.floor(unit(f"{variant.name}|{item.id}|latency|{nonce}") * variant.jitter_ms)
    latency = (variant.base_ms + variant.per_output_token_ms * output_tokens + jitter) * plan.latency_multiplier
    return StandinOutcome(text, input_tokens, output_tokens, latency)


class StandinProvider:
    """LLMProvider for the stand-in. A request names its item, variant and nonce in options."""

    system = "standin"

    def __init__(self, cfg: VariantsConfig, clock: Any | None = None) -> None:
        self.cfg = cfg
        self.clock = clock  # a SimClock to advance by the simulated latency, or None

    def complete(self, request: ChatRequest) -> ChatResult:
        opts = request.options
        item: DatasetItem | None = opts.get("item")
        variant = self.cfg.variant(opts.get("variant", "pro"))
        if item is None:
            # A free-form prompt (examples, smoke tests): a short deterministic echo, clearly labelled.
            item = DatasetItem(
                id="adhoc",
                route="adhoc",
                input=request.prompt,
                reference=f"Stand-in reply (not a model) to: {request.prompt[:200]}",
                expected={},
            )
        outcome = simulate(self.cfg, variant, item, request.prompt, str(opts.get("nonce", "0")), opts.get("plan"))
        if self.clock is not None:
            self.clock.advance_ms(outcome.latency_ms)
        if outcome.error:
            raise ProviderError("stand-in provider rate limited the call (simulated incident)", outcome.error, 429)
        return ChatResult(
            text=outcome.completion or "",
            input_tokens=outcome.input_tokens,
            output_tokens=outcome.output_tokens,
            response_model=variant.model,
            finish_reason="stop",
            tokens_estimated=True,
        )
