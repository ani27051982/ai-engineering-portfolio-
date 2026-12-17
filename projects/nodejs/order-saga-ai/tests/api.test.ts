// Tests for the HTTP API: idempotent order creation, reviews, dead letters,
// health and listings.
//
// Author: Animesh Kumar Dubey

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

describe("read-only listings for the operations UI", () => {
  it("GET /orders lists orders newest first with saga state, filters by status and never returns payment data", async () => {
    const { app, system, clock } = await setup();
    const first = (await post(app, "l-1", orderInput())).json().orderId;
    clock.advance(1000);
    const second = (await post(app, "l-2", orderInput({ paymentToken: "tok_suspected_fraud" }))).json().orderId;
    await system.drain();

    const all = (await app.inject({ method: "GET", url: "/orders" })).json().orders;
    expect(all.map((o: { id: string }) => o.id)).toEqual([second, first]);
    expect(all[1]).toMatchObject({ id: first, customerId: "cust-001", status: "completed", sagaState: "COMPLETED", totalCents: 18900 });
    expect(all[0]).toMatchObject({ status: "on_hold", sagaState: "AWAITING_HUMAN" });
    expect(Object.keys(all[0]).sort()).toEqual(["createdAt", "customerId", "id", "sagaState", "status", "totalCents", "updatedAt"]);

    const completed = (await app.inject({ method: "GET", url: "/orders?status=completed" })).json().orders;
    expect(completed.map((o: { id: string }) => o.id)).toEqual([first]);
    expect((await app.inject({ method: "GET", url: "/orders?limit=1" })).json().orders).toHaveLength(1);
  });

  it("GET /orders rejects an unknown status and a limit outside 1 to 200", async () => {
    const { app } = await setup();
    expect((await app.inject({ method: "GET", url: "/orders?status=shipped" })).statusCode).toBe(400);
    expect((await app.inject({ method: "GET", url: "/orders?limit=0" })).statusCode).toBe(400);
    expect((await app.inject({ method: "GET", url: "/orders?limit=201" })).statusCode).toBe(400);
    expect((await app.inject({ method: "GET", url: "/orders?limit=abc" })).statusCode).toBe(400);
    expect((await app.inject({ method: "GET", url: "/orders" })).json()).toEqual({ orders: [] });
  });

  it("GET /agent/decisions returns guarded decisions with the proposal, outcome and reasons, newest first", async () => {
    const { app, system, clock } = await setup();
    await post(app, "d-1", orderInput({ lines: [{ sku: "STOVE-MINI", quantity: 3 }] }));
    await system.drain();
    clock.advance(1000);
    await post(app, "d-2", orderInput({ paymentToken: "tok_suspected_fraud" }));
    await system.drain();

    const { decisions } = (await app.inject({ method: "GET", url: "/agent/decisions" })).json();
    expect(decisions).toHaveLength(2);
    // The agent itself chose to escalate the suspected fraud: an accepted decision whose action is escalation.
    expect(decisions[0].decision).toMatchObject({ trigger: "payment_declined", action: "escalate_to_human", outcome: "accepted", reviewRequired: true });
    expect(decisions[1]).toMatchObject({ issueId: expect.stringMatching(/-issue-1$/) });
    expect(decisions[1].decision).toMatchObject({
      category: "stock_shortage",
      action: "ship_partial",
      outcome: "accepted",
      reasons: [],
      proposed: { action: "ship_partial" },
      provider: "stub",
    });
    expect((await app.inject({ method: "GET", url: "/agent/decisions?outcome=escalated" })).json().decisions).toEqual([]);
    expect((await app.inject({ method: "GET", url: "/agent/decisions?outcome=accepted&limit=1" })).json().decisions).toHaveLength(1);
    expect((await app.inject({ method: "GET", url: "/agent/decisions?outcome=maybe" })).statusCode).toBe(400);
  });

  it("GET /agent/decisions?outcome=escalated shows a proposal the guardrails overruled, with the reasons", async () => {
    const { app, system } = await setup({ policy: { confidenceThreshold: 0.95 } });
    await post(app, "e-1", orderInput({ lines: [{ sku: "STOVE-MINI", quantity: 3 }] }));
    await system.drain();
    const [entry] = (await app.inject({ method: "GET", url: "/agent/decisions?outcome=escalated" })).json().decisions;
    expect(entry.decision).toMatchObject({
      outcome: "escalated",
      action: "escalate_to_human",
      reasons: ["low_confidence"],
      proposed: { action: "ship_partial" },
    });
  });

  it("GET /catalog lists every product with its free stock, which drops after a reservation", async () => {
    const { app, system } = await setup();
    const before = (await app.inject({ method: "GET", url: "/catalog" })).json().products;
    expect(before).toHaveLength(10);
    expect(before.find((p: { sku: string }) => p.sku === "TENT-2P")).toEqual({
      sku: "TENT-2P",
      name: "Two-person trail tent",
      priceCents: 18900,
      available: 10,
      substitutes: [],
    });
    expect(before.find((p: { sku: string }) => p.sku === "LAMP-150")).toMatchObject({ available: 0, substitutes: ["LAMP-300"] });
    await post(app, "c-1", orderInput({ lines: [{ sku: "TENT-2P", quantity: 2 }] }));
    await system.drain();
    const after = (await app.inject({ method: "GET", url: "/catalog" })).json().products;
    expect(after.find((p: { sku: string }) => p.sku === "TENT-2P").available).toBe(8);
  });
});
