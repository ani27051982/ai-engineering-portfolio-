// Tests for the HTTP API: idempotent order creation, reviews, dead letters,
// health and listings.
//
// Author: Animesh Kumar Dubey

import { afterEach, describe, expect, it, vi } from "vitest";
import type { FastifyInstance } from "fastify";
import { loadSettings } from "../src/config.js";
import { redactPayload } from "../src/messaging/redact.js";
import { buildProbeServer, buildServer } from "../src/server.js";
import { failing } from "./compensation.scenarios.js";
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

  it("GET /dead-letters lists failed messages and POST /dead-letters/:id/replay requeues once, while the order waits for it", async () => {
    const { app, system } = await setup({ broker: { maxAttempts: 2 } });
    const created = await post(app, "k-6", orderInput({ shippingAddress: { ...ADDRESS, postalCode: "00000" } }));
    const orderId: string = created.json().orderId;
    const restore = failing(system, "payments", "VoidPayment");
    await system.drain();
    restore();
    const listed = (await app.inject({ method: "GET", url: "/dead-letters" })).json().deadLetters;
    expect(listed.map((d: { type: string }) => d.type)).toEqual(["VoidPayment", "CreateShipment"]);
    expect((await app.inject({ method: "GET", url: `/orders/${orderId}` })).json().status).toBe("on_hold");
    // The order is being cancelled: its shipment must not be created any more, its payment must still be voided.
    const shipment = await app.inject({ method: "POST", url: `/dead-letters/${listed[1].id}/replay` });
    expect(shipment.statusCode).toBe(409);
    expect(shipment.json()).toEqual({ error: `not replayed: order ${orderId} no longer waits for CreateShipment (its saga is COMPENSATING)` });
    expect(await system.broker.depth("shipping.commands")).toBe(0);
    expect(listed[0]).toMatchObject({ type: "VoidPayment", topic: "payments.commands", attempts: 2 });
    const replay = `/dead-letters/${listed[0].id}/replay`;
    expect((await app.inject({ method: "POST", url: replay })).statusCode).toBe(200);
    expect((await app.inject({ method: "POST", url: replay })).statusCode).toBe(409);
    expect((await app.inject({ method: "POST", url: "/dead-letters/999/replay" })).statusCode).toBe(404);
    expect((await app.inject({ method: "POST", url: "/dead-letters/99999999999999999999/replay" })).statusCode).toBe(400);
    expect(await system.broker.depth("payments.commands")).toBe(1);
    await system.drain();
    expect((await app.inject({ method: "GET", url: `/orders/${orderId}` })).json()).toMatchObject({ status: "cancelled", saga: { state: "CANCELLED" } });
  });

  it("shows no payment token, address or free text of a dead letter, and no token in an order's timeline", async () => {
    const { app, system } = await setup({ broker: { maxAttempts: 1 } });
    for (const [name, type] of [["payments", "AuthorizePayment"], ["shipping", "CreateShipment"], ["issue-agent", "ResolveIssue"]] as const) failing(system, name, type);
    const secret = { paymentToken: "tok_live_4242", shippingAddress: { ...ADDRESS, name: "Robin Q. Vale" } };
    const paid = (await post(app, "s-1", orderInput(secret))).json().orderId;
    await post(app, "s-2", orderInput({ ...secret, note: "My daughter Ines is home alone until six" }));
    await system.broker.publish({
      messageId: "s-3",
      topic: "shipping.commands",
      type: "CreateShipment",
      payload: { orderId: paid, address: { ...ADDRESS, name: "Robin Q. Vale" }, lines: [{ sku: "TENT-2P", quantity: 1, unitPriceCents: 18900 }] },
      headers: { orderId: paid },
    });
    await system.drain();
    const res = await app.inject({ method: "GET", url: "/dead-letters" });
    const byType = Object.fromEntries(res.json().deadLetters.map((d: { type: string; payload: unknown }) => [d.type, d.payload]));
    expect(byType.AuthorizePayment).toEqual({ orderId: paid, amountCents: 18900, paymentToken: "[hidden]", attempt: 1 });
    expect(byType.CreateShipment).toEqual({
      orderId: paid,
      address: { name: "[hidden]", street: "[hidden]", city: "[hidden]", postalCode: "[hidden]", country: "[hidden]" },
      lines: [{ sku: "TENT-2P", quantity: 1, unitPriceCents: 18900 }],
    });
    expect(byType.ResolveIssue).toMatchObject({ context: { trigger: "customer_note", order: { note: "[hidden]", customerId: "cust-001" } } });
    const order = await app.inject({ method: "GET", url: `/orders/${paid}` });
    expect(order.json().timeline.find((t: { type: string }) => t.type === "AuthorizePayment").detail).toEqual({ orderId: paid, amountCents: 18900, attempt: 1 });
    for (const body of [res.body, order.body]) for (const text of ["tok_live_4242", "Robin", "Alder Way", "Ines"]) expect(body).not.toContain(text);
    // The letter itself is whole, so a replay sends the original.
    expect((await system.broker.deadLetters()).find((d) => d.type === "AuthorizePayment")!.payload).toMatchObject({ paymentToken: "tok_live_4242" });
  });

  it("hides a poison payload that is not an object, and unknown fields", () => {
    expect(redactPayload("tok_live_4242")).toBe("[hidden]");
    expect(redactPayload({ orderId: "ord-1", lines: "three tents for Robin", extra: [{ iban: 1 }], gone: null })).toEqual({
      orderId: "ord-1",
      lines: "[hidden]",
      extra: [{ iban: "[hidden]" }],
      gone: null,
    });
  });

  it("limits both work lists, and /health counts without reading them", async () => {
    const { app, system } = await setup();
    const review = { orderId: "ord-1", trigger: "payment_declined", category: null, proposedAction: null, reasons: [], context: { trigger: "payment_declined", order: { lines: [] }, failure: {} } } as const;
    await system.store.transaction(async (tx) => {
      for (let i = 1; i <= 201; i++) {
        await tx.deadLetters.insert({ messageId: `m-${i}`, topic: "saga.replies", type: "X", payload: {}, headers: {}, attempts: 1, lastError: null, deadAt: i });
        await tx.agent.insertReview({ ...review, id: `rev-${i}`, issueId: `i-${i}`, context: review.context as never, reasons: [], createdAt: i });
      }
    });
    await system.store.agent.resolveReview("rev-1", { action: "cancel_and_refund", reviewer: "sam", note: null }, 1);
    await system.store.agent.resolveReview("rev-2", { action: "cancel_and_refund", reviewer: "sam", note: null }, 2);
    await system.store.deadLetters.markReplayed(7, 1);
    const ids = async (url: string, list: "deadLetters" | "reviews") => (await app.inject({ method: "GET", url })).json()[list].map((x: { id: unknown }) => x.id);
    const letters = await ids("/dead-letters", "deadLetters");
    expect([letters.length, letters[0], letters[49]]).toEqual([50, 201, 152]); // the newest
    expect(await ids("/dead-letters?limit=200", "deadLetters")).toHaveLength(200);
    expect(await ids("/reviews?limit=2", "reviews")).toEqual(["rev-3", "rev-4"]); // the longest waiting
    expect(await ids("/reviews?status=resolved&limit=1", "reviews")).toEqual(["rev-2"]); // the latest
    expect(await ids("/reviews?status=all&limit=2", "reviews")).toEqual(["rev-201", "rev-200"]);
    for (const url of ["/dead-letters?limit=201", "/reviews?limit=0"]) expect((await app.inject({ method: "GET", url })).statusCode).toBe(400);
    const lists = [vi.spyOn(system.broker, "deadLetters"), vi.spyOn(system.agent, "listReviews")];
    expect((await app.inject({ method: "GET", url: "/health" })).json()).toMatchObject({ deadLetters: 200, openReviews: 199 });
    for (const list of lists) expect(list).not.toHaveBeenCalled();
  });

  it("refuses text that Postgres could not store, so both stores answer alike", async () => {
    const { app, system } = await setup();
    for (const note of ["a \u0000", "a \ud83d"]) expect((await post(app, "z-1", orderInput({ note }))).statusCode).toBe(400);
    expect((await post(app, "z-1", orderInput({ shippingAddress: { ...ADDRESS, city: "\u0000" } }))).json().issues).toEqual([
      { path: "shippingAddress.city", message: "contains a character that cannot be stored" },
    ]);
    expect((await post(app, "z-2", orderInput({ note: "Leave it at the door \u{1f600}" }))).statusCode).toBe(201);
    const resolve = await app.inject({ method: "POST", url: "/reviews/rev-1/resolve", payload: { action: "proceed", reviewer: "sam\u0000" } });
    expect(resolve.statusCode).toBe(400);
    expect((await app.inject({ method: "GET", url: "/orders/ord%00" })).statusCode).toBe(404);
    expect((await app.inject({ method: "GET", url: "/agent/decisions?orderId=%00" })).statusCode).toBe(400);
    expect(await system.store.orders.count()).toBe(1);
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
    const mine = (await app.inject({ method: "GET", url: `/agent/decisions?limit=1&orderId=${decisions[1].orderId}` })).json().decisions;
    expect(mine).toEqual([decisions[1]]);
    expect((await app.inject({ method: "GET", url: "/agent/decisions?orderId=ord-none" })).json().decisions).toEqual([]);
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
