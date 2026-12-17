// Tests for trace context: traceparent round trips and one trace across API,
// relay and consumers.
//
// Author: Animesh Kumar Dubey

import { ROOT_CONTEXT, trace } from "@opentelemetry/api";
import type { ReadableSpan } from "@opentelemetry/sdk-trace-base";
import { describe, expect, it } from "vitest";
import { buildServer } from "../src/server.js";
import { createTelemetry, extractTraceparent, injectTraceparent, startSpan } from "../src/tracing.js";
import { makeSystem, orderInput } from "./helpers.js";

const INCOMING_TRACE = "4bf92f3577b34da6a3ce929d0e0e4736";
const INCOMING_SPAN = "00f067aa0ba902b7";

function byName(spans: ReadableSpan[], name: string): ReadableSpan[] {
  return spans.filter((s) => s.name === name);
}

function parentOf(spans: ReadableSpan[], child: ReadableSpan): ReadableSpan | undefined {
  return spans.find((s) => s.spanContext().spanId === child.parentSpanContext?.spanId);
}

describe("trace context", () => {
  it("round-trips a W3C traceparent and ignores malformed headers", () => {
    const { tracer } = createTelemetry();
    const { span, ctx } = startSpan(tracer, "x", ROOT_CONTEXT);
    const header = injectTraceparent(ctx)!;
    expect(header).toMatch(/^00-[0-9a-f]{32}-[0-9a-f]{16}-01$/);
    const restored = trace.getSpanContext(extractTraceparent(header))!;
    expect(restored).toMatchObject({ traceId: span.spanContext().traceId, spanId: span.spanContext().spanId, isRemote: true });
    for (const bad of [undefined, "", "garbage", `00-${"0".repeat(32)}-${INCOMING_SPAN}-01`, `01-${INCOMING_TRACE}-${INCOMING_SPAN}`]) {
      expect(extractTraceparent(bad)).toBe(ROOT_CONTEXT);
    }
    expect(injectTraceparent(ROOT_CONTEXT)).toBeUndefined();
  });

  it("links one order's spans across the API, outbox relay, consumers and the agent call in a single trace", async () => {
    const { system, exporter } = await makeSystem();
    const app = buildServer(system);
    const res = await app.inject({
      method: "POST",
      url: "/orders",
      headers: { "idempotency-key": "trace-1", traceparent: `00-${INCOMING_TRACE}-${INCOMING_SPAN}-01` },
      payload: orderInput({ paymentToken: "tok_processor_flaky" }),
    });
    expect(res.statusCode).toBe(201);
    expect(res.json().traceId).toBe(INCOMING_TRACE);
    await system.drain();

    const spans = exporter.getFinishedSpans();
    const http = byName(spans, "POST /orders")[0]!;
    expect(http.parentSpanContext?.spanId).toBe(INCOMING_SPAN);

    const orderSpans = spans.filter((s) => s.attributes["order.id"] !== undefined || s.name.startsWith("publish"));
    expect(new Set(orderSpans.map((s) => s.spanContext().traceId))).toEqual(new Set([INCOMING_TRACE]));

    const firstPublish = byName(spans, "publish ReserveInventory")[0]!;
    expect(parentOf(spans, firstPublish)).toBe(http);
    const reserve = byName(spans, "consume ReserveInventory")[0]!;
    expect(parentOf(spans, reserve)).toBe(firstPublish);
    const reply = byName(spans, "publish InventoryReserved")[0]!;
    expect(parentOf(spans, reply)).toBe(reserve);

    const decide = byName(spans, "agent.decide")[0]!;
    expect(parentOf(spans, decide)?.name).toBe("consume ResolveIssue");
    const llm = byName(spans, "llm.call")[0]!;
    expect(parentOf(spans, llm)).toBe(decide);
    expect(llm.attributes["gen_ai.system"]).toBe("stub");

    // The chain is unbroken from the final reply back to the HTTP request.
    let span: ReadableSpan | undefined = byName(spans, "consume ShipmentCreated")[0];
    let hops = 0;
    while (span && span !== http) {
      span = parentOf(spans, span);
      hops++;
    }
    expect(span).toBe(http);
    expect(hops).toBeGreaterThan(10);
    await app.close();
  });
});
