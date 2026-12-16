import { ROOT_CONTEXT, trace } from "@opentelemetry/api";
import { describe, expect, it } from "vitest";
import type { GuardedDecision } from "../src/agent/policy.js";
import { TOPICS, type ResolveIssue } from "../src/contracts.js";
import type { Delivery } from "../src/messaging/broker.js";
import type { HandlerContext } from "../src/messaging/consumer.js";
import { SimulatedCrash } from "../src/messaging/outbox.js";
import { ScriptedProvider, decisionJson, makeSystem, place } from "./helpers.js";

/** Takes the ResolveIssue command the saga sent for a fresh order with a note. */
async function resolveIssueDelivery(system: ReturnType<typeof makeSystem>["system"]): Promise<Delivery<ResolveIssue>> {
  place(system, { note: "Please leave it at the gate" });
  system.relay.runOnce();
  const delivery = system.broker.receive(TOPICS.agent);
  if (!delivery) throw new Error("no ResolveIssue");
  return delivery as Delivery<ResolveIssue>;
}

function emitted(system: ReturnType<typeof makeSystem>["system"]): GuardedDecision[] {
  return system.db
    .prepare(`SELECT payload FROM outbox WHERE type = 'IssueDecided' ORDER BY id`)
    .all()
    .map((r) => JSON.parse(String(r.payload)) as GuardedDecision);
}

describe("issue agent", () => {
  it("caches decisions by issue id: a second ResolveIssue with a new message id does not call the model", async () => {
    const provider = new ScriptedProvider(() => decisionJson({ category: "delivery_instruction", action: "proceed" }));
    const { system } = makeSystem({ provider });
    const delivery = await resolveIssueDelivery(system);
    const consumer = system.consumers.find((c) => c.name === "issue-agent")!;
    system.broker.publish(delivery); // first copy (the leased one stays hidden)
    system.broker.publish({ ...delivery, messageId: "different-message-same-issue" });
    expect(await consumer.processOne()).toBe(true);
    expect(await consumer.processOne()).toBe(true);
    expect(provider.calls).toBe(1);
    const decisions = emitted(system);
    expect(decisions).toHaveLength(2);
    expect(decisions[1]).toEqual(decisions[0]);
  });

  it("reuses stored model output after a crash between the model call and the decision commit", async () => {
    const provider = new ScriptedProvider(() => decisionJson({ category: "delivery_instruction", action: "proceed" }));
    const { system } = makeSystem({ provider });
    const delivery = await resolveIssueDelivery(system);
    const span = trace.wrapSpanContext({ traceId: "1".repeat(32), spanId: "2".repeat(16), traceFlags: 1 });
    const crashing: HandlerContext = { ctx: ROOT_CONTEXT, span, transact: () => { throw new SimulatedCrash("before decision commit"); } };
    await expect(system.agent.handler(delivery, crashing)).rejects.toThrow(SimulatedCrash);
    expect(provider.calls).toBe(1);
    expect(emitted(system)).toHaveLength(0);

    system.broker.nack(delivery, "crash");
    await system.drain();
    expect(provider.calls).toBe(1);
    expect(emitted(system)).toHaveLength(1);
    expect(system.orders.getOrder(delivery.payload.orderId)!.saga.state).toBe("COMPLETED");
  });

  it("escalates to a human when the provider fails", async () => {
    const provider = new ScriptedProvider(() => {
      throw new Error("upstream timeout");
    });
    const { system } = makeSystem({ provider });
    const orderId = place(system, { paymentToken: "tok_processor_flaky" });
    await system.drain();
    expect(system.orders.getOrder(orderId)!.saga.state).toBe("AWAITING_HUMAN");
    expect(system.agent.listReviews("open")[0]).toMatchObject({ orderId, reasons: ["agent_error"], category: null });
  });

  it("routes an out-of-policy model decision to the review queue instead of executing it", async () => {
    const provider = new ScriptedProvider(() => decisionJson({ category: "payment_declined", action: "cancel_and_refund", confidence: 0.99 }));
    const { system } = makeSystem({ provider });
    const orderId = place(system, { lines: [{ sku: "BOTTLE-1L", quantity: 1 }], shippingAddress: { name: "R", street: "No number", city: "X", postalCode: "97201", country: "US" } });
    await system.drain();
    // Wrong category for an address problem: never executed.
    const order = system.orders.getOrder(orderId)!;
    expect(order.saga.state).toBe("AWAITING_HUMAN");
    expect(system.payments.authorizations(orderId)[0]?.status).toBe("authorized");
    expect(system.agent.listReviews("open")[0]?.reasons).toEqual(["category_not_allowed"]);
  });

  it("an over-limit substitution is reviewed; the reviewer can approve it with an offered SKU only", async () => {
    const { system } = makeSystem();
    const orderId = place(system, { lines: [{ sku: "PACK-45", quantity: 1 }] });
    await system.drain();
    const [review] = system.agent.listReviews("open");
    expect(review).toMatchObject({ reasons: ["substitution_over_limit"], proposedAction: "substitute_item" });
    expect(review!.allowedActions).toEqual(["ship_partial", "substitute_item", "request_customer_info", "cancel_and_refund"]);

    const bad = system.agent.resolveReview(review!.id, { action: "substitute_item", substituteSku: "TENT-2P", reviewer: "sam" }, ROOT_CONTEXT);
    expect(bad).toMatchObject({ ok: false, status: 400 });
    const denied = system.agent.resolveReview(review!.id, { action: "escalate_to_human", reviewer: "sam" }, ROOT_CONTEXT);
    expect(denied).toMatchObject({ ok: false, status: 400 });

    const ok = system.agent.resolveReview(review!.id, { action: "substitute_item", substituteSku: "PACK-55", reviewer: "sam", note: "approved upgrade" }, ROOT_CONTEXT);
    expect(ok.ok).toBe(true);
    expect(system.agent.resolveReview(review!.id, { action: "cancel_and_refund", reviewer: "sam" }, ROOT_CONTEXT)).toMatchObject({ ok: false, status: 409 });
    await system.drain();
    const order = system.orders.getOrder(orderId)!;
    expect(order.saga.state).toBe("COMPLETED");
    expect(order.lines).toEqual([{ sku: "PACK-55", quantity: 1, unitPriceCents: 21900 }]);
  });

  it("a low-confidence change request is held for review and resumes when the reviewer says proceed", async () => {
    const { system } = makeSystem();
    const orderId = place(system, { note: "Could you swap the bottle for a different colour?", lines: [{ sku: "BOTTLE-1L", quantity: 1 }] });
    await system.drain();
    const [review] = system.agent.listReviews("open");
    expect(review).toMatchObject({ category: "change_request", reasons: ["low_confidence"] });
    system.agent.resolveReview(review!.id, { action: "proceed", reviewer: "sam" }, ROOT_CONTEXT);
    await system.drain();
    expect(system.orders.getOrder(orderId)!.saga.state).toBe("COMPLETED");
    expect(system.agent.listReviews("resolved")[0]).toMatchObject({ resolutionAction: "proceed", reviewer: "sam" });
  });
});
