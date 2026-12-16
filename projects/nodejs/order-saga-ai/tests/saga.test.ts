import { ROOT_CONTEXT } from "@opentelemetry/api";
import { describe, expect, it } from "vitest";
import { TOPICS } from "../src/contracts.js";
import { ADDRESS, makeSystem, place, timelineTypes } from "./helpers.js";

const decided = (system: ReturnType<typeof makeSystem>["system"], orderId: string) =>
  system.orders
    .getOrder(orderId)!
    .timeline.filter((t) => t.type === "IssueDecided" && t.direction === "in")
    .map((t) => t.detail as { action: string; outcome: string; reasons: string[] });

describe("saga", () => {
  it("happy path: reserve, authorize, ship, complete", async () => {
    const { system } = makeSystem();
    const orderId = place(system, { lines: [{ sku: "TENT-2P", quantity: 1 }, { sku: "BOTTLE-1L", quantity: 2 }] });
    await system.drain();
    const order = system.orders.getOrder(orderId)!;
    expect(order.status).toBe("completed");
    expect(order.totalCents).toBe(18900 + 2 * 1900);
    expect(order.saga).toMatchObject({ state: "COMPLETED", completedSteps: ["inventory", "payment"], paymentAttempts: 1 });
    expect(order.saga.trackingNumber).toMatch(/^LTS/);
    expect(timelineTypes(system, orderId)).toEqual([
      "ReserveInventory",
      "InventoryReserved",
      "AuthorizePayment",
      "PaymentAuthorized",
      "CreateShipment",
      "ShipmentCreated",
    ]);
    expect(system.inventory.reservedFor(orderId)).toEqual([
      { sku: "BOTTLE-1L", quantity: 2 },
      { sku: "TENT-2P", quantity: 1 },
    ]);
    expect(system.shipping.shipment(orderId)).not.toBeNull();
    expect(system.agent.calls).toBe(0);
  });

  it("transient payment decline: the agent retries the payment and the order completes", async () => {
    const { system } = makeSystem();
    const orderId = place(system, { paymentToken: "tok_processor_flaky" });
    await system.drain();
    const order = system.orders.getOrder(orderId)!;
    expect(order.saga).toMatchObject({ state: "COMPLETED", paymentAttempts: 2, paymentRetries: 1 });
    expect(decided(system, orderId).map((d) => d.action)).toEqual(["retry_payment"]);
  });

  it("repeated decline: retry, then cancel_and_refund releases the reserved inventory", async () => {
    const { system } = makeSystem();
    const orderId = place(system, { paymentToken: "tok_processor_down", lines: [{ sku: "TENT-2P", quantity: 3 }] });
    await system.drain();
    const order = system.orders.getOrder(orderId)!;
    expect(order.status).toBe("cancelled");
    expect(order.saga.completedSteps).toEqual([]);
    expect(decided(system, orderId).map((d) => d.action)).toEqual(["retry_payment", "cancel_and_refund"]);
    expect(timelineTypes(system, orderId, "out").slice(-1)).toEqual(["ReleaseInventory"]);
    expect(system.inventory.available("TENT-2P")).toBe(10);
    expect(system.payments.authorizations(orderId)).toEqual([]);
  });

  it("insufficient funds puts the order on hold waiting for the customer", async () => {
    const { system } = makeSystem();
    const orderId = place(system, { paymentToken: "tok_insufficient_funds" });
    await system.drain();
    const order = system.orders.getOrder(orderId)!;
    expect(order.status).toBe("on_hold");
    expect(order.saga.state).toBe("AWAITING_CUSTOMER");
    expect(order.saga.pendingIssueId).toBe(`${orderId}-issue-1`);
  });

  it("partial stock: ship_partial reduces the order to what is available", async () => {
    const { system } = makeSystem();
    const orderId = place(system, { lines: [{ sku: "STOVE-MINI", quantity: 3 }, { sku: "BOTTLE-1L", quantity: 1 }] });
    await system.drain();
    const order = system.orders.getOrder(orderId)!;
    expect(order.saga.state).toBe("COMPLETED");
    expect(order.lines.map((l) => [l.sku, l.quantity])).toEqual([["STOVE-MINI", 2], ["BOTTLE-1L", 1]]);
    expect(order.totalCents).toBe(2 * 4900 + 1900);
    expect(system.payments.authorizations(orderId)[0]?.amountCents).toBe(2 * 4900 + 1900);
    expect(decided(system, orderId)[0]).toMatchObject({ action: "ship_partial", outcome: "accepted" });
  });

  it("out of stock with an approved substitute: substitute_item keeps the original price", async () => {
    const { system } = makeSystem();
    const orderId = place(system, { lines: [{ sku: "LAMP-150", quantity: 2 }] });
    await system.drain();
    const order = system.orders.getOrder(orderId)!;
    expect(order.saga.state).toBe("COMPLETED");
    expect(order.lines).toEqual([{ sku: "LAMP-300", quantity: 2, unitPriceCents: 2900 }]);
    expect(system.inventory.available("LAMP-300")).toBe(18);
  });

  it("invalid address after payment: asks the customer, keeping payment and stock", async () => {
    const { system } = makeSystem();
    const orderId = place(system, { shippingAddress: { ...ADDRESS, postalCode: "9720" } });
    await system.drain();
    const order = system.orders.getOrder(orderId)!;
    expect(order.saga).toMatchObject({ state: "AWAITING_CUSTOMER", completedSteps: ["inventory", "payment"] });
    const rejected = order.timeline.find((t) => t.type === "AddressRejected")!;
    expect(rejected.detail).toMatchObject({ problems: ["postal code must be 5 digits"] });
  });

  it("delivery-instruction note: the agent says proceed before any step runs", async () => {
    const { system } = makeSystem();
    const orderId = place(system, { note: "Please leave the parcel at the side door" });
    await system.drain();
    expect(timelineTypes(system, orderId).slice(0, 3)).toEqual(["ResolveIssue", "IssueDecided", "ReserveInventory"]);
    expect(system.orders.getOrder(orderId)!.saga.state).toBe("COMPLETED");
  });

  it("suspected fraud goes to a reviewer, whose cancel compensates in reverse order", async () => {
    const { system } = makeSystem();
    const orderId = place(system, { paymentToken: "tok_suspected_fraud" });
    await system.drain();
    expect(system.orders.getOrder(orderId)!.saga.state).toBe("AWAITING_HUMAN");
    const [review] = system.agent.listReviews("open");
    expect(review).toMatchObject({ orderId, category: "payment_declined", proposedAction: "escalate_to_human", reasons: ["agent_escalated"] });
    const result = system.agent.resolveReview(review!.id, { action: "cancel_and_refund", reviewer: "sam" }, ROOT_CONTEXT);
    expect(result.ok).toBe(true);
    await system.drain();
    const order = system.orders.getOrder(orderId)!;
    expect(order.saga.state).toBe("CANCELLED");
    expect(order.saga.cancelReason).toBe("cancelled by reviewer sam: cancel_and_refund");
    expect(system.inventory.available("TENT-2P")).toBe(10);
  });

  it("address problem cancelled by a reviewer voids the payment before releasing inventory", async () => {
    const { system } = makeSystem({ policy: { confidenceThreshold: 0.95 } });
    const orderId = place(system, { shippingAddress: { ...ADDRESS, street: "Alder Way" } });
    await system.drain();
    const [review] = system.agent.listReviews("open");
    expect(review?.reasons).toEqual(["low_confidence"]);
    system.agent.resolveReview(review!.id, { action: "cancel_and_refund", reviewer: "sam" }, ROOT_CONTEXT);
    await system.drain();
    expect(timelineTypes(system, orderId).slice(-5)).toEqual([
      "ReviewResolved",
      "VoidPayment",
      "PaymentVoided",
      "ReleaseInventory",
      "InventoryReleased",
    ]);
    expect(system.payments.authorizations(orderId)[0]?.status).toBe("voided");
  });

  it("ignores replies that do not match the current state", async () => {
    const { system } = makeSystem();
    const orderId = place(system);
    await system.drain();
    system.broker.publish({
      messageId: "late-1",
      topic: TOPICS.saga,
      type: "PaymentDeclined",
      payload: { orderId, attempt: 1, declineCode: "insufficient_funds" },
      headers: { orderId },
    });
    await system.drain();
    const order = system.orders.getOrder(orderId)!;
    expect(order.saga.state).toBe("COMPLETED");
    expect(order.timeline.at(-1)).toMatchObject({ direction: "ignored", type: "PaymentDeclined" });
  });
});
