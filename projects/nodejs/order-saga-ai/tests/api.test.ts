import { afterEach, describe, expect, it } from "vitest";
import type { FastifyInstance } from "fastify";
import { loadSettings } from "../src/config.js";
import { buildProbeServer, buildServer } from "../src/server.js";
import { ADDRESS, makeSystem, orderInput } from "./helpers.js";

let app: FastifyInstance | null = null;

async function setup(options: Parameters<typeof makeSystem>[0] = {}) {
  const made = await makeSystem(options);
  app = buildServer(made.system);
  return { ...made, app };
}

afterEach(async () => {
  await app?.close();
  app = null;
});

const post = (a: FastifyInstance, key: string | null, payload: unknown) =>
  a.inject({ method: "POST", url: "/orders", headers: key ? { "idempotency-key": key } : {}, payload: payload as object });

describe("HTTP API", () => {
  it("POST /orders creates once per Idempotency-Key and replays the same order", async () => {
    const { app, system } = await setup();
    const first = await post(app, "k-1", orderInput());
    expect(first.statusCode).toBe(201);
    expect(first.json()).toMatchObject({ status: "processing" });
    const again = await post(app, "k-1", orderInput());
    expect(again.statusCode).toBe(200);
    expect(again.headers["idempotent-replayed"]).toBe("true");
    expect(again.json().orderId).toBe(first.json().orderId);
    expect(await system.store.orders.count()).toBe(1);
    expect(await system.relay.pending()).toBe(1);
  });

  it("rejects a reused key with a different body, a missing key and an invalid body", async () => {
    const { app } = await setup();
    await post(app, "k-2", orderInput());
    const conflict = await post(app, "k-2", orderInput({ lines: [{ sku: "BAG-20F", quantity: 1 }] }));
    expect(conflict.statusCode).toBe(409);
    expect((await post(app, null, orderInput())).statusCode).toBe(400);
    const invalid = await post(app, "k-3", orderInput({ lines: [{ sku: "NOPE", quantity: 0 }] }));
    expect(invalid.statusCode).toBe(400);
    expect(invalid.json().issues.map((i: { path: string }) => i.path)).toEqual(["lines.0.sku", "lines.0.quantity"]);
  });

  it("GET /orders/:id returns status, saga state and the timeline with agent decisions", async () => {
    const { app, system } = await setup();
    const created = await post(app, "k-4", orderInput({ lines: [{ sku: "STOVE-MINI", quantity: 3 }] }));
    await system.drain();
    const res = await app.inject({ method: "GET", url: `/orders/${created.json().orderId}` });
    expect(res.statusCode).toBe(200);
    const body = res.json();
    expect(body).toMatchObject({ status: "completed", totalCents: 9800, saga: { state: "COMPLETED" } });
    const decision = body.timeline.find((t: { type: string; direction: string }) => t.type === "IssueDecided" && t.direction === "in");
    expect(decision.detail).toMatchObject({ category: "stock_shortage", action: "ship_partial", outcome: "accepted", provider: "stub" });
    expect(decision.detail.customerMessage).toContain("Part of order");
    expect((await app.inject({ method: "GET", url: "/orders/ord-missing" })).statusCode).toBe(404);
  });

  it("GET /reviews lists the queue and POST /reviews/:id/resolve validates and resolves", async () => {
    const { app, system } = await setup();
    const created = await post(app, "k-5", orderInput({ paymentToken: "tok_suspected_fraud" }));
    await system.drain();
    const list = await app.inject({ method: "GET", url: "/reviews" });
    const [review] = list.json().reviews;
    expect(review).toMatchObject({ orderId: created.json().orderId, status: "open" });

    const url = `/reviews/${review.id}/resolve`;
    expect((await app.inject({ method: "POST", url, payload: { action: "ship_partial", reviewer: "sam" } })).statusCode).toBe(400);
    expect((await app.inject({ method: "POST", url, payload: { reviewer: "sam" } })).statusCode).toBe(400);
    expect((await app.inject({ method: "POST", url: "/reviews/rev-none/resolve", payload: { action: "cancel_and_refund", reviewer: "sam" } })).statusCode).toBe(404);
    const ok = await app.inject({ method: "POST", url, payload: { action: "cancel_and_refund", reviewer: "sam", note: "card flagged" } });
    expect(ok.statusCode).toBe(200);
    expect(ok.json()).toMatchObject({ status: "resolved", resolutionAction: "cancel_and_refund" });
    expect((await app.inject({ method: "POST", url, payload: { action: "cancel_and_refund", reviewer: "sam" } })).statusCode).toBe(409);
    await system.drain();
    expect((await app.inject({ method: "GET", url: `/orders/${review.orderId}` })).json().status).toBe("cancelled");
    expect((await app.inject({ method: "GET", url: "/reviews?status=resolved" })).json().reviews).toHaveLength(1);
    expect((await app.inject({ method: "GET", url: "/reviews?status=bogus" })).statusCode).toBe(400);
  });

  it("GET /dead-letters lists failed messages and POST /dead-letters/:id/replay requeues once", async () => {
    const { app, system } = await setup({ broker: { maxAttempts: 2 } });
    await post(app, "k-6", orderInput({ shippingAddress: { ...ADDRESS, postalCode: "00000" } }));
    await system.drain();
    const { deadLetters } = (await app.inject({ method: "GET", url: "/dead-letters" })).json();
    expect(deadLetters).toHaveLength(1);
    expect(deadLetters[0]).toMatchObject({ type: "CreateShipment", topic: "shipping.commands", attempts: 2 });
    const replay = `/dead-letters/${deadLetters[0].id}/replay`;
    expect((await app.inject({ method: "POST", url: replay })).statusCode).toBe(200);
    expect((await app.inject({ method: "POST", url: replay })).statusCode).toBe(409);
    expect((await app.inject({ method: "POST", url: "/dead-letters/999/replay" })).statusCode).toBe(404);
    expect(await system.broker.depth("shipping.commands")).toBe(1);
  });

  it("GET /health reports the agent provider and queue state", async () => {
    const { app } = await setup();
    await post(app, "k-7", orderInput());
    const health = (await app.inject({ method: "GET", url: "/health" })).json();
    expect(health).toEqual({
      status: "ok",
      transport: "queue",
      database: "sqlite",
      redis: "off",
      agent: { provider: "stub", model: "rule-based stand-in (not a model)" },
      queueDepth: 0,
      outboxPending: 1,
      deadLetters: 0,
      openReviews: 0,
    });
  });

  it("a worker serves only the probes: /live and /health answer, the order API does not exist", async () => {
    const { system } = await makeSystem();
    const probes = buildProbeServer(system);
    expect((await probes.inject({ method: "GET", url: "/live" })).json()).toEqual({ status: "ok" });
    expect((await probes.inject({ method: "GET", url: "/health" })).json()).toMatchObject({ status: "ok", database: "sqlite", redis: "off" });
    expect((await probes.inject({ method: "POST", url: "/orders", payload: {} })).statusCode).toBe(404);
    await probes.close();
    expect(loadSettings({}).role).toBe("all");
    expect(loadSettings({ PROCESS_ROLE: "worker" }).role).toBe("worker");
    expect(() => loadSettings({ PROCESS_ROLE: "cron" })).toThrow(/all, api or worker/);
  });
});
