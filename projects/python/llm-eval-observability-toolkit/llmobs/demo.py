# Demo traffic generator: one simulated day (data/scenarios/demo_day.yaml) of requests from three
# fictional apps, traced through the SDK with a simulated clock, with five incidents (an error
# burst, leaked phone numbers, a latency spike, invented claims, a cost overrun) that should make
# the alert rules fire. Every choice is a unit() hash, so the day is identical on every run and in
# the Java implementation. The README's numbers come from this run.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import logging
import math
import time
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from typing import Any

from llmobs.collector import span_ingested_message
from llmobs.config import DatasetItem, Scenario, VariantsConfig
from llmobs.sdk.exporter import BatchSpanExporter, InProcessTransport
from llmobs.sdk.instrument import InstrumentedLLM, pseudonymous_user
from llmobs.sdk.providers import ChatRequest, ProviderError
from llmobs.sdk.tracer import SimClock, Tracer
from llmobs.standin import CallPlan, StandinProvider, build_prompt
from llmobs.util import DeterministicIds, dt_to_ns, iso, round_half_up, unit

log = logging.getLogger("llmobs.demo")


def _pick(weights: list[tuple[Any, float]], u: float) -> Any:
    """Cumulative weights in file order against u in [0, 1)."""
    acc = 0.0
    for value, weight in weights:
        acc += float(weight)
        if u < acc:
            return value
    return weights[-1][0]


def _minutes(hhmm: str) -> int:
    h, m = hhmm.split(":")
    return int(h) * 60 + int(m)


def plan_request(scenario: Scenario, items_by_route: dict[str, list[DatasetItem]], i: int) -> dict[str, Any]:
    """Everything request i does, before any span is made (pure function of the scenario)."""
    offset_s = math.floor(i * 86400 / scenario.requests)
    traffic = _pick([(t, t["weight"]) for t in scenario.traffic], unit(f"demo|{i}|app"))
    variant = _pick(list(traffic["variants"].items()), unit(f"demo|{i}|variant"))
    route_items = items_by_route[traffic["route"]]
    item = route_items[math.floor(unit(f"demo|{i}|item") * len(route_items))]
    user = f"user-{math.floor(unit(f'demo|{i}|user') * scenario.users) + 1}"
    plan = CallPlan()
    active = []
    for inc in scenario.incidents:
        if inc["app"] != traffic["app"] or not _minutes(inc["from"]) * 60 <= offset_s < _minutes(inc["to"]) * 60:
            continue
        active.append(inc["type"])
        if inc["type"] == "errors" and unit(f"demo|{i}|error") < float(inc["rate"]):
            plan.fail_latency_ms = float(inc["error_latency_ms"])
        elif inc["type"] == "latency_spike":
            plan.latency_multiplier *= float(inc["multiplier"])
        elif inc["type"] == "verbose":
            plan.extra_weaknesses.append(("incident", {"type": "verbose", "factor": int(inc["factor"])}))
        elif inc["type"] == "weakness":
            plan.extra_weaknesses.append(("incident", dict(inc["weakness"])))
    return {
        "i": i,
        "offset_s": offset_s,
        "app": traffic["app"],
        "route": traffic["route"],
        "variant": variant,
        "item": item,
        "user": user,
        "plan": plan,
        "incidents": active,
    }


def emit_request(
    req: dict[str, Any], day_start_ns: int, tracer: Tracer, clock: SimClock, llm: InstrumentedLLM, variants: VariantsConfig
) -> bool:
    """Make the spans of one request; returns False when the llm call failed."""
    i, item, app, route = req["i"], req["item"], req["app"], req["route"]
    clock.set(day_start_ns + req["offset_s"] * 1_000_000_000)
    variant = variants.variant(req["variant"])
    request = ChatRequest(
        prompt=build_prompt(variants, item),
        model=variant.model,
        options={"item": item, "variant": req["variant"], "nonce": str(i), "plan": req["plan"]},
    )
    tags = {"app.name": app, "app.route": route, "user.id": pseudonymous_user(req["user"])}
    extra = {"llmobs.variant": req["variant"]}

    def call(documents: list[str] | None = None) -> bool:
        try:
            llm.chat(request, app=app, route=route, user_id=req["user"], documents=documents, extra_attributes=extra)
            return True
        except ProviderError:
            return False

    if app == "support-bot":
        with tracer.span("agent support-bot", "agent", tags) as agent:
            with tracer.span(f"tool {item.tool_name}", "tool", {"tool.name": item.tool_name or ""}):
                clock.advance_ms(20 + math.floor(unit(f"demo|{i}|tool") * 20))
            ok = call()
            if not ok:
                agent.set_status("ERROR", "llm call failed")
            clock.advance_ms(5)
        return ok
    if app == "docs-assistant":
        with tracer.span("rag docs-assistant", "chain", tags) as chain:
            with tracer.span(
                "retrieve kestrel-docs",
                "retrieval",
                {"llmobs.retrieval.documents": [llm.redactor.redact(d)[0] for d in item.context]},
            ):
                clock.advance_ms(30 + math.floor(unit(f"demo|{i}|retrieval") * 30))
            ok = call(list(item.context))
            if not ok:
                chain.set_status("ERROR", "llm call failed")
            clock.advance_ms(5)
        return ok
    return call()


def run_demo(
    platform: Any, scenario: Scenario, items: list[DatasetItem], *, transport: Any = None, evaluate_alerts: Any = None
) -> dict[str, Any]:
    """Generate the day, ingest it, run online evaluation, evaluate alerts every simulated minute.

    transport: where spans go (default: the platform's collector in this process).
    evaluate_alerts: callable(at) -> transitions dict (default: the platform's alert engine).
    """
    started = time.perf_counter()
    variants = platform.shared.variants
    day = datetime.fromisoformat(scenario.day).replace(tzinfo=UTC)
    day_ns, day_end = dt_to_ns(day), day + timedelta(days=1)
    # The simulated day may lie ahead of the wall clock; it must be browsable all the same.
    platform.clock = lambda: max(datetime.now(UTC), day_end)
    clock = SimClock(day_ns)
    exporter = BatchSpanExporter(
        transport or InProcessTransport(platform.ingest),
        service_name="demo-traffic",
        background=False,
        max_queue=100_000,
        max_batch=500,
    )
    tracer = Tracer(exporter, clock=clock, ids=DeterministicIds(scenario.name), redactor=platform.redactor)
    span_count = Counter()
    tracer.on_finish.append(lambda s: span_count.update([s.kind]))
    llm = InstrumentedLLM(StandinProvider(variants, clock), tracer, platform.redactor)
    by_route: dict[str, list[DatasetItem]] = defaultdict(list)
    for item in items:
        by_route[item.route].append(item)
    per_app: dict[str, Counter] = defaultdict(Counter)
    trace_ids: list[str] = []
    for i in range(scenario.requests):
        req = plan_request(scenario, by_route, i)
        ok = emit_request(req, day_ns, tracer, clock, llm, variants)
        per_app[req["app"]]["requests"] += 1
        per_app[req["app"]]["errors"] += 0 if ok else 1
        if exporter.queued() >= 500:
            exporter.flush()
            exporter.require_delivered()
    exporter.flush()
    exporter.require_delivered()
    generated_s = time.perf_counter() - started

    if transport is None:
        # Kafka mode: the outbox goes to the broker; the demo still evaluates in-process so the alert
        # timeline does not depend on consumer lag (a running consumer re-evaluates idempotently).
        if platform.bus is None:
            platform.relay.drain()
            for trace_id in (DeterministicIds(scenario.name).trace_id() for _ in range(scenario.requests)):
                trace_ids.append(trace_id)
                for row in platform.store.get_trace(trace_id):
                    platform.online.handle(span_ingested_message(row))
    evaluate = evaluate_alerts or platform.alerts.evaluate
    timeline: list[dict[str, Any]] = []
    alerts_started = time.perf_counter()
    for minute in range(1, 24 * 60 + 1):
        at = day + timedelta(minutes=minute)
        for t in evaluate(at)["transitions"]:
            timeline.append({"at": iso(at), **t})
    alerts_s = time.perf_counter() - alerts_started
    if transport is None:
        platform.relay.drain()
    summary = {
        "scenario": scenario.name,
        "day": scenario.day,
        "requests": scenario.requests,
        "spans": sum(span_count.values()),
        "spans_by_kind": dict(sorted(span_count.items())),
        "apps": {app: dict(c) for app, c in sorted(per_app.items())},
        "alert_timeline": timeline,
        "timings_s": {
            "generate_and_ingest": round_half_up(generated_s, 3),
            "alerts_1440_evaluations": round_half_up(alerts_s, 3),
        },
        "exporter": {"sent": exporter.sent, "dropped": exporter.dropped, "rejected": exporter.rejected},
    }
    log.info(
        "demo day finished",
        extra={"requests": scenario.requests, "spans": summary["spans"], "alert_transitions": len(timeline)},
    )
    return summary
