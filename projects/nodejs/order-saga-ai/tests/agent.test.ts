// Tests for the issue agent: decision caching, crash recovery, provider failure
// and review flows.
//
// Author: Animesh Kumar Dubey

import { ROOT_CONTEXT, trace } from "@opentelemetry/api";
import { describe, expect, it } from "vitest";
import type { GuardedDecision } from "../src/agent/policy.js";
import { TOPICS, type ResolveIssue } from "../src/contracts.js";
import type { Delivery } from "../src/messaging/broker.js";
import type { HandlerContext } from "../src/messaging/consumer.js";
import { SimulatedCrash } from "../src/messaging/outbox.js";
import { ScriptedProvider, decisionJson, makeSystem, place, sagaState, view } from "./helpers.js";

/** Takes the ResolveIssue command the saga sent for a fresh order with a note. */
async function resolveIssueDelivery(system: Awaited<ReturnType<typeof makeSystem>>["system"]): Promise<Delivery<ResolveIssue>> {
  await place(system, { note: "Please leave it at the gate" });
  await system.relay.runOnce();
  const delivery = await system.broker.receive(TOPICS.agent);
  if (!delivery) throw new Error("no ResolveIssue");
  return delivery as Delivery<ResolveIssue>;
}

async function emitted(system: Awaited<ReturnType<typeof makeSystem>>["system"]): Promise<GuardedDecision[]> {
  return (await system.store.outbox.byType("IssueDecided")).map((r) => r.payload as GuardedDecision);
}

describe("issue agent", () => {
  it("caches decisions by issue id: a second ResolveIssue with a new message id does not call the model", async () => {
    const provider = new ScriptedProvider(() => decisionJson({ category: "delivery_instruction", action: "proceed" }));
    const { system } = await makeSystem({ provider });
    const delivery = await resolveIssueDelivery(system);
    const consumer = system.consumers.find((c) => c.name === "issue-agent")!;
    await system.broker.publish(delivery); // first copy (the leased one stays hidden)
    await system.broker.publish({ ...delivery, messageId: "different-message-same-issue" });
    expect(await consumer.processOne()).toBe(true);
    expect(await consumer.processOne()).toBe(true);
    expect(provider.calls).toBe(1);
    const decisions = await emitted(system);
    expect(decisions).toHaveLength(2);
    expect(decisions[1]).toEqual(decisions[0]);
  });

  it("reuses stored model output after a crash between the model call and the decision commit", async () => {
    const provider = new ScriptedProvider(() => decisionJson({ category: "delivery_instruction", action: "proceed" }));
    const { system } = await makeSystem({ provider });
    const delivery = await resolveIssueDelivery(system);
    const span = trace.wrapSpanContext({ traceId: "1".repeat(32), spanId: "2".repeat(16), traceFlags: 1 });
    const crashing: HandlerContext = { ctx: ROOT_CONTEXT, span, transact: async () => { throw new SimulatedCrash("before decision commit"); } };
    await expect(system.agent.handler(delivery, crashing)).rejects.toThrow(SimulatedCrash);
    expect(provider.calls).toBe(1);
    expect(await emitted(system)).toHaveLength(0);

    await system.broker.nack(delivery, "crash");
    await system.drain();
    expect(provider.calls).toBe(1);
    expect(await emitted(system)).toHaveLength(1);
    expect(await sagaState(system, delivery.payload.orderId)).toBe("COMPLETED");
  });

  it("escalates to a human when the provider fails", async () => {
    const provider = new ScriptedProvider(() => {
      throw new Error("upstream timeout");
    });
    const { system } = await makeSystem({ provider });
    const orderId = await place(system, { paymentToken: "tok_processor_flaky" });
    await system.drain();
    expect((await view(system, orderId)).saga.state).toBe("AWAITING_HUMAN");
    expect((await system.agent.listReviews("open"))[0]).toMatchObject({ orderId, reasons: ["agent_error"], category: null });
  });

  it("routes an out-of-policy model decision to the review queue instead of executing it", async () => {
    const provider = new ScriptedProvider(() => decisionJson({ category: "payment_declined", action: "cancel_and_refund", confidence: 0.99 }));
    const { system } = await makeSystem({ provider });
    const orderId = await place(system, { lines: [{ sku: "BOTTLE-1L", quantity: 1 }], shippingAddress: { name: "R", street: "No number", city: "X", postalCode: "97201", country: "US" } });
    await system.drain();
    // Wrong category for an address problem: never executed.
    const order = await view(system, orderId);
    expect(order.saga.state).toBe("AWAITING_HUMAN");
    expect((await system.payments.authorizations(orderId))[0]?.status).toBe("authorized");
    expect((await system.agent.listReviews("open"))[0]?.reasons).toEqual(["category_not_allowed"]);
  });

  it("an over-limit substitution is reviewed; the reviewer can approve it with an offered SKU only", async () => {
    const { system } = await makeSystem();
    const orderId = await place(system, { lines: [{ sku: "PACK-45", quantity: 1 }] });
    await system.drain();
    const [review] = await system.agent.listReviews("open");
    expect(review).toMatchObject({ reasons: ["substitution_over_limit"], proposedAction: "substitute_item" });
    expect(review!.allowedActions).toEqual(["substitute_item", "request_customer_info", "cancel_and_refund"]);
    // Nothing is in stock, so a partial shipment would be an empty parcel.
    const empty = await system.agent.resolveReview(review!.id, { action: "ship_partial", reviewer: "sam" }, ROOT_CONTEXT);
    expect(empty).toMatchObject({ ok: false, status: 400 });

    const bad = await system.agent.resolveReview(review!.id, { action: "substitute_item", substituteSku: "TENT-2P", reviewer: "sam" }, ROOT_CONTEXT);
    expect(bad).toMatchObject({ ok: false, status: 400 });
    const denied = await system.agent.resolveReview(review!.id, { action: "escalate_to_human", reviewer: "sam" }, ROOT_CONTEXT);
    expect(denied).toMatchObject({ ok: false, status: 400 });

    const ok = await system.agent.resolveReview(review!.id, { action: "substitute_item", substituteSku: "PACK-55", reviewer: "sam", note: "approved upgrade" }, ROOT_CONTEXT);
    expect(ok.ok).toBe(true);
    expect(await system.agent.resolveReview(review!.id, { action: "cancel_and_refund", reviewer: "sam" }, ROOT_CONTEXT)).toMatchObject({ ok: false, status: 409 });
    await system.drain();
    const order = await view(system, orderId);
    expect(order.saga.state).toBe("COMPLETED");
    expect(order.lines).toEqual([{ sku: "PACK-55", quantity: 1, unitPriceCents: 21900 }]);
  });

  it("a low-confidence change request is held for review and resumes when the reviewer says proceed", async () => {
    const { system } = await makeSystem();
    const orderId = await place(system, { note: "Could you swap the bottle for a different colour?", lines: [{ sku: "BOTTLE-1L", quantity: 1 }] });
    await system.drain();
    const [review] = await system.agent.listReviews("open");
    expect(review).toMatchObject({ category: "change_request", reasons: ["low_confidence"] });
    await system.agent.resolveReview(review!.id, { action: "proceed", reviewer: "sam" }, ROOT_CONTEXT);
    await system.drain();
    expect((await view(system, orderId)).saga.state).toBe("COMPLETED");
    expect((await system.agent.listReviews("resolved"))[0]).toMatchObject({ resolutionAction: "proceed", reviewer: "sam" });
  });
});
