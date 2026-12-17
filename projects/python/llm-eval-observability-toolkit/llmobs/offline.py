# Offline evaluation runs and the regression gate. A run sends every dataset item through the
# instrumented SDK (so offline runs show up as traces in the collector when one is given), scores
# the exported span with the same evaluators as live traffic plus reference_match, and writes a
# report with quality, cost and latency per variant and per route. The gate compares a candidate
# report with a baseline report using config/gate.yaml.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import logging
from collections import defaultdict
from datetime import UTC, datetime
from typing import Any

from llmobs.config import DatasetItem, GateConfig, PriceTable, VariantsConfig
from llmobs.evaluators import EvalResult, EvaluatorSet, SpanView
from llmobs.sdk.exporter import BatchSpanExporter
from llmobs.sdk.instrument import InstrumentedLLM
from llmobs.sdk.providers import ChatRequest
from llmobs.sdk.redaction import Redactor
from llmobs.sdk.tracer import SimClock, Tracer
from llmobs.standin import StandinProvider, build_prompt
from llmobs.util import DeterministicIds, dt_to_ns, duration_ms, iso, percentile, round_half_up

log = logging.getLogger("llmobs.offline")

OFFLINE_APP = "offline-eval"
# latency is judged by the gate through p95, not per item (config/gate.yaml)
NOT_IN_ITEM_PASS = ("latency_slo",)


class _NullExporter:
    def export(self, span: dict[str, Any]) -> None:
        pass

    def flush(self) -> None:
        pass


def _summary(items: list[dict[str, Any]]) -> dict[str, Any]:
    n = len(items)
    passed = sum(1 for i in items if i["passed"])
    evaluators: dict[str, dict[str, Any]] = {}
    counts: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    judge_scores: list[float] = []
    for item in items:
        for r in item["results"]:
            counts[r["evaluator"]][0] += 1
            counts[r["evaluator"]][1] += 1 if r["passed"] else 0
            if r["evaluator"] == "llm_judge" and r["score"] is not None:
                judge_scores.append(r["score"])
    for name in sorted(counts):
        total, ok = counts[name]
        evaluators[name] = {"total": total, "passed": ok, "pass_rate": round_half_up(ok / total, 4)}
    latencies = sorted(i["latency_ms"] for i in items)
    costs = [i["cost_usd"] for i in items if i["cost_usd"] is not None]
    return {
        "items": n,
        "items_passed": passed,
        "pass_rate": round_half_up(passed / n, 4) if n else 0.0,
        "evaluators": evaluators,
        "judge_mean_score": round_half_up(sum(judge_scores) / len(judge_scores), 4) if judge_scores else None,
        "cost_usd": round_half_up(sum(costs), 8) if costs else None,
        "input_tokens": sum(i["input_tokens"] for i in items),
        "output_tokens": sum(i["output_tokens"] for i in items),
        "latency_ms": {"p50": percentile(latencies, 50), "p95": percentile(latencies, 95), "p99": percentile(latencies, 99)},
    }


def run_offline(
    variant_name: str,
    items: list[DatasetItem],
    variants: VariantsConfig,
    prices: PriceTable,
    evaluators: EvaluatorSet,
    redactor: Redactor,
    *,
    dataset_name: str,
    transport: Any = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    variant = variants.variant(variant_name)
    now = (now or datetime.now(UTC)).astimezone(UTC)
    run_id = f"offline-{variant_name}"
    clock = SimClock(dt_to_ns(now))
    exporter: Any = (
        BatchSpanExporter(transport, service_name=OFFLINE_APP, background=False, max_queue=10_000, max_batch=200)
        if transport is not None
        else _NullExporter()
    )
    finished: list[dict[str, Any]] = []
    tracer = Tracer(exporter, clock=clock, ids=DeterministicIds(run_id))
    tracer.on_finish.append(lambda span: finished.append(span.to_dict()))
    llm = InstrumentedLLM(StandinProvider(variants, clock), tracer, redactor)
    out_items: list[dict[str, Any]] = []
    for item in items:
        request = ChatRequest(
            prompt=build_prompt(variants, item),
            model=variant.model,
            options={"item": item, "variant": variant_name, "nonce": "offline"},
        )
        llm.chat(
            request,
            app=OFFLINE_APP,
            route=item.route,
            documents=list(item.context) if item.route == "rag.answer" else None,
            extra_attributes={"llmobs.run_id": run_id, "llmobs.variant": variant_name},
        )
        span = finished[-1]
        attrs = span["attributes"]
        latency = duration_ms(span["start_time_unix_nano"], span["end_time_unix_nano"])
        view = SpanView(span["trace_id"], span["span_id"], "llm", span["status"]["code"], item.route, latency, attrs)
        results: list[EvalResult] = evaluators.evaluate(view, expected=item.expected)
        cost = prices.cost(variant.model, attrs.get("gen_ai.usage.input_tokens"), attrs.get("gen_ai.usage.output_tokens"))
        out_items.append(
            {
                "id": item.id,
                "route": item.route,
                "passed": all(r.passed for r in results if r.evaluator not in NOT_IN_ITEM_PASS),
                "latency_ms": latency,
                "input_tokens": attrs.get("gen_ai.usage.input_tokens", 0),
                "output_tokens": attrs.get("gen_ai.usage.output_tokens", 0),
                "cost_usd": float(cost) if cost is not None else None,
                "trace_id": span["trace_id"],
                "completion": attrs.get("gen_ai.completion", ""),
                "results": [r.to_dict() for r in results],
            }
        )
    exporter.flush()
    by_route: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for it in out_items:
        by_route[it["route"]].append(it)
    report = {
        "run_id": run_id,
        "dataset": dataset_name,
        "variant": variant_name,
        "model": variant.model,
        "created_at": iso(now),
        "summary": _summary(out_items),
        "by_route": {route: _summary(rows) for route, rows in sorted(by_route.items())},
        "items": out_items,
    }
    s = report["summary"]
    log.info(
        "offline run finished",
        extra={
            "run_id": run_id,
            "items": s["items"],
            "pass_rate": s["pass_rate"],
            "cost_usd": s["cost_usd"],
            "p95_ms": s["latency_ms"]["p95"],
        },
    )
    return report


# ---------------------------------------------------------------- gate


class GateInputError(ValueError):
    """The two reports cannot be compared (exit code 2)."""


def gate(baseline: dict[str, Any], candidate: dict[str, Any], cfg: GateConfig) -> dict[str, Any]:
    for name, report in (("baseline", baseline), ("candidate", candidate)):
        if not isinstance(report, dict) or "summary" not in report or "run_id" not in report:
            raise GateInputError(f"{name} is not an offline run report")
    if baseline.get("dataset") != candidate.get("dataset"):
        raise GateInputError(f"reports are for different datasets: {baseline.get('dataset')} vs {candidate.get('dataset')}")
    b, c = baseline["summary"], candidate["summary"]
    checks: list[dict[str, Any]] = []

    def drop_check(name: str, base: float, cand: float, limit: float) -> None:
        change = round_half_up(cand - base, 4)
        checks.append(
            {"name": name, "baseline": base, "candidate": cand, "change": change, "limit": limit, "passed": -change <= limit}
        )

    def ratio_check(name: str, base: float | None, cand: float | None, limit: float) -> None:
        base_v, cand_v = base or 0.0, cand or 0.0
        change = 0.0 if base_v == 0 else round_half_up(cand_v / base_v - 1, 4)
        checks.append(
            {"name": name, "baseline": base, "candidate": cand, "change": change, "limit": limit, "passed": change <= limit}
        )

    drop_check("pass_rate", b["pass_rate"], c["pass_rate"], cfg.max_pass_rate_drop)
    for name, stats in sorted(b["evaluators"].items()):
        if name in NOT_IN_ITEM_PASS:
            continue
        cand_rate = c["evaluators"].get(name, {}).get("pass_rate", 0.0)
        drop_check(f"evaluator:{name}", stats["pass_rate"], cand_rate, cfg.max_evaluator_drop)
    ratio_check("cost_usd", b["cost_usd"], c["cost_usd"], cfg.max_cost_increase)
    ratio_check("latency_p95_ms", b["latency_ms"]["p95"], c["latency_ms"]["p95"], cfg.max_p95_latency_increase)
    failures = [ch["name"] for ch in checks if not ch["passed"]]
    return {
        "passed": not failures,
        "baseline": baseline["run_id"],
        "candidate": candidate["run_id"],
        "checks": checks,
        "failures": failures,
    }


def gate_markdown(verdict: dict[str, Any]) -> str:
    lines = [
        f"### Offline eval gate: {'PASS' if verdict['passed'] else 'FAIL'}",
        f"baseline `{verdict['baseline']}`, candidate `{verdict['candidate']}`",
        "",
        "| check | baseline | candidate | change | limit | result |",
        "|---|---|---|---|---|---|",
    ]
    for ch in verdict["checks"]:
        lines.append(
            f"| {ch['name']} | {ch['baseline']} | {ch['candidate']} | {ch['change']:+.4f} | "
            f"{ch['limit']} | {'pass' if ch['passed'] else 'FAIL'} |"
        )
    return "\n".join(lines) + "\n"


def report_markdown(report: dict[str, Any]) -> str:
    s = report["summary"]
    lines = [
        f"### Offline run `{report['run_id']}` ({report['model']}, stand-in)",
        "",
        f"Items passed {s['items_passed']}/{s['items']} (pass rate {s['pass_rate']}), cost "
        f"{s['cost_usd']} USD, p95 latency {s['latency_ms']['p95']} ms, judge mean {s['judge_mean_score']}",
        "",
        "| evaluator | passed | total | pass rate |",
        "|---|---|---|---|",
    ]
    for name, e in s["evaluators"].items():
        lines.append(f"| {name} | {e['passed']} | {e['total']} | {e['pass_rate']} |")
    return "\n".join(lines) + "\n"
