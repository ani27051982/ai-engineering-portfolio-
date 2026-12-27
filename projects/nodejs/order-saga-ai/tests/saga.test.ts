// Tests for the order saga: happy path, payment, stock and address issues,
// reviews and compensation.
//
// Author: Animesh Kumar Dubey

import { ROOT_CONTEXT } from "@opentelemetry/api";
import { describe, expect, it } from "vitest";
import { TOPICS } from "../src/contracts.js";
import { ADDRESS, makeSystem, place, timelineTypes, view } from "./helpers.js";

const decided = async (system: Awaited<ReturnType<typeof makeSystem>>["system"], orderId: string) =>
  (await view(system, orderId))
    .timeline.filter((t) => t.type === "IssueDecided" && t.direction === "in")
    .map((t) => t.detail as { action: string; outcome: string; reasons: string[] });

describe("saga", () => {
  it("happy path: reserve, authorize, ship, complete", async () => {
    const { system } = await makeSystem();
    const orderId = await place(system, { lines: [{ sku: "TENT-2P", quantity: 1 }, { sku: "BOTTLE-1L", quantity: 2 }] });
    await system.drain();
    const order = await view(system, orderId);
    expect(order.status).toBe("completed");
    expect(order.totalCents).toBe(18900 + 2 * 1900);
    expect(order.saga).toMatchObject({ state: "COMPLETED", completedSteps: ["inventory", "payment"], paymentAttempts: 1 });
    expect(order.saga.trackingNumber).toMatch(/^LTS/);
    expect(await timelineTypes(system, orderId)).toEqual([
      "ReserveInventory",
      "InventoryReserved",
      "AuthorizePayment",
      "PaymentAuthorized",
      "CreateShipment",
      "ShipmentCreated",
    ]);
    expect(await system.inventory.reservedFor(orderId)).toEqual([
      { sku: "BOTTLE-1L", quantity: 2 },
      { sku: "TENT-2P", quantity: 1 },
    ]);
    expect(await system.shipping.shipment(orderId)).not.toBeNull();
    expect(system.agent.calls).toBe(0);
  });

  it("transient payment decline: the agent retries the payment and the order completes", async () => {
    const { system } = await makeSystem();
    const orderId = await place(system, { paymentToken: "tok_processor_flaky" });
    await system.drain();
    const order = await view(system, orderId);
    expect(order.saga).toMatchObject({ state: "COMPLETED", paymentAttempts: 2, paymentRetries: 1 });
    expect((await decided(system, orderId)).map((d) => d.action)).toEqual(["retry_payment"]);
  });

  it("repeated decline: retry, then cancel_and_refund releases the reserved inventory", async () => {
    const { system } = await makeSystem();
    const orderId = await place(system, { paymentToken: "tok_processor_down", lines: [{ sku: "TENT-2P", quantity: 3 }] });
    await system.drain();
    const order = await view(system, orderId);
    expect(order.status).toBe("cancelled");
    expect(order.saga.completedSteps).toEqual([]);
    expect((await decided(system, orderId)).map((d) => d.action)).toEqual(["retry_payment", "cancel_and_refund"]);
    expect((await timelineTypes(system, orderId, "out")).slice(-1)).toEqual(["ReleaseInventory"]);
    expect(await system.inventory.available("TENT-2P")).toBe(10);
    expect(await system.payments.authorizations(orderId)).toEqual([]);
  });

  it("insufficient funds puts the order on hold waiting for the customer", async () => {
    const { system } = await makeSystem();
    const orderId = await place(system, { paymentToken: "tok_insufficient_funds" });
    await system.drain();
    const order = await view(system, orderId);
    expect(order.status).toBe("on_hold");
    expect(order.saga.state).toBe("AWAITING_CUSTOMER");
    expect(order.saga.pendingIssueId).toBe(`${orderId}-issue-1`);
  });

  it("partial stock: ship_partial reduces the order to what is available", async () => {
    const { system } = await makeSystem();
    const orderId = await place(system, { lines: [{ sku: "STOVE-MINI", quantity: 3 }, { sku: "BOTTLE-1L", quantity: 1 }] });
    await system.drain();
    const order = await view(system, orderId);
    expect(order.saga.state).toBe("COMPLETED");
    expect(order.lines.map((l) => [l.sku, l.quantity])).toEqual([["STOVE-MINI", 2], ["BOTTLE-1L", 1]]);
    expect(order.totalCents).toBe(2 * 4900 + 1900);
    expect((await system.payments.authorizations(orderId))[0]?.amountCents).toBe(2 * 4900 + 1900);
    expect((await decided(system, orderId))[0]).toMatchObject({ action: "ship_partial", outcome: "accepted" });
  });

  it("out of stock with an approved substitute: substitute_item keeps the original price", async () => {
    const { system } = await makeSystem();
    const orderId = await place(system, { lines: [{ sku: "LAMP-150", quantity: 2 }] });
    await system.drain();
    const order = await view(system, orderId);
    expect(order.saga.state).toBe("COMPLETED");
    expect(order.lines).toEqual([{ sku: "LAMP-300", quantity: 2, unitPriceCents: 2900 }]);
    expect(await system.inventory.available("LAMP-300")).toBe(18);
  });

  it("invalid address after payment: asks the customer, keeping payment and stock", async () => {
    const { system } = await makeSystem();
    const orderId = await place(system, { shippingAddress: { ...ADDRESS, postalCode: "9720" } });
    await system.drain();
    const order = await view(system, orderId);
    expect(order.saga).toMatchObject({ state: "AWAITING_CUSTOMER", completedSteps: ["inventory", "payment"] });
    const rejected = order.timeline.find((t) => t.type === "AddressRejected")!;
    expect(rejected.detail).toMatchObject({ problems: ["postal code must be 5 digits"] });
  });

  it("delivery-instruction note: the agent says proceed before any step runs", async () => {
    const { system } = await makeSystem();
    const orderId = await place(system, { note: "Please leave the parcel at the side door" });
    await system.drain();
    expect((await timelineTypes(system, orderId)).slice(0, 3)).toEqual(["ResolveIssue", "IssueDecided", "ReserveInventory"]);
    expect((await view(system, orderId)).saga.state).toBe("COMPLETED");
  });

  it("suspected fraud goes to a reviewer, whose cancel compensates in reverse order", async () => {
    const { system } = await makeSystem();
    const orderId = await place(system, { paymentToken: "tok_suspected_fraud" });
    await system.drain();
    expect((await view(system, orderId)).saga.state).toBe("AWAITING_HUMAN");
    const [review] = await system.agent.listReviews("open");
    expect(review).toMatchObject({ orderId, category: "payment_declined", proposedAction: "escalate_to_human", reasons: ["agent_escalated"] });
    const result = await system.agent.resolveReview(review!.id, { action: "cancel_and_refund", reviewer: "sam" }, ROOT_CONTEXT);
    expect(result.ok).toBe(true);
    await system.drain();
    const order = await view(system, orderId);
    expect(order.saga.state).toBe("CANCELLED");
    expect(order.saga.cancelReason).toBe("cancelled by reviewer sam: cancel_and_refund");
    expect(await system.inventory.available("TENT-2P")).toBe(10);
  });

  it("address problem cancelled by a reviewer voids the payment before releasing inventory", async () => {
    const { system } = await makeSystem({ policy: { confidenceThreshold: 0.95 } });
    const orderId = await place(system, { shippingAddress: { ...ADDRESS, street: "Alder Way" } });
    await system.drain();
    const [review] = await system.agent.listReviews("open");
    expect(review?.reasons).toEqual(["low_confidence"]);
    await system.agent.resolveReview(review!.id, { action: "cancel_and_refund", reviewer: "sam" }, ROOT_CONTEXT);
    await system.drain();
    expect((await timelineTypes(system, orderId)).slice(-5)).toEqual([
      "ReviewResolved",
      "VoidPayment",
      "PaymentVoided",
      "ReleaseInventory",
      "InventoryReleased",
    ]);
    expect((await system.payments.authorizations(orderId))[0]?.status).toBe("voided");
  });

  it("ignores replies that do not match the current state", async () => {
    const { system } = await makeSystem();
    const orderId = await place(system);
    await system.drain();
    (await system.broker.publish({
      messageId: "late-1",
      topic: TOPICS.saga,
      type: "PaymentDeclined",
      payload: { orderId, attempt: 1, declineCode: "insufficient_funds" },
      headers: { orderId },
    }));
    await system.drain();
    const order = await view(system, orderId);
    expect(order.saga.state).toBe("COMPLETED");
    expect(order.timeline.at(-1)).toMatchObject({ direction: "ignored", type: "PaymentDeclined" });
  });
  it("two lines with one SKU are reserved together", async () => {
    const { system } = await makeSystem();
    const orderId = await place(system, { lines: [{ sku: "TENT-2P", quantity: 1 }, { sku: "TENT-2P", quantity: 1 }] });
    await system.drain();
    const order = await view(system, orderId);
    expect(order.saga.state).toBe("COMPLETED");
    expect(order.lines).toHaveLength(2);
    expect(await system.inventory.reservedFor(orderId)).toEqual([{ sku: "TENT-2P", quantity: 2 }]);
    expect(await system.inventory.available("TENT-2P")).toBe(8);
  });

  it("a substitution that turns a line into a SKU the order already holds completes, each line at its own price", async () => {
    const { system } = await makeSystem();
    const orderId = await place(system, { lines: [{ sku: "LAMP-150", quantity: 1 }, { sku: "LAMP-300", quantity: 1 }] });
    await system.drain();
    const order = await view(system, orderId);
    expect(order.saga.state).toBe("COMPLETED");
    expect(order.totalCents).toBe(2900 + 3900);
    expect(order.lines).toEqual([
      { sku: "LAMP-300", quantity: 1, unitPriceCents: 2900 },
      { sku: "LAMP-300", quantity: 1, unitPriceCents: 3900 },
    ]);
    expect(await system.inventory.available("LAMP-300")).toBe(18);
  });

  it("the sum of the lines of a SKU decides whether it is short, and a partial shipment shares what is there", async () => {
    const { system } = await makeSystem({ policy: { refundLimitCents: 50000 } });
    const orderId = await place(system, { lines: [{ sku: "TENT-2P", quantity: 6 }, { sku: "TENT-2P", quantity: 6 }] });
    await system.drain();
    const order = await view(system, orderId);
    expect(order.timeline.find((t) => t.type === "StockShortage")!.detail).toMatchObject({ shortages: [{ sku: "TENT-2P", requested: 12, available: 10 }] });
    expect(order.saga.state).toBe("COMPLETED");
    expect(order.lines.map((l) => l.quantity)).toEqual([6, 4]);
    expect(order.totalCents).toBe(10 * 18900);
    expect(await system.inventory.available("TENT-2P")).toBe(0);
  });

  it("never lets a partial shipment of nothing through, even if a message asks for it", async () => {
    const { system } = await makeSystem();
    const orderId = await place(system, { lines: [{ sku: "PACK-45", quantity: 1 }] });
    await system.drain();
    const [review] = await system.agent.listReviews("open");
    await system.broker.publish({
      messageId: "old-1",
      topic: TOPICS.saga,
      type: "ReviewResolved",
      payload: { orderId, issueId: review!.issueId, reviewId: review!.id, action: "ship_partial", reviewer: "sam" },
      headers: { orderId },
    });
    await system.drain();
    const order = await view(system, orderId);
    expect(order.saga).toMatchObject({ state: "CANCELLED", cancelReason: "nothing available to ship (reviewer sam: ship_partial)" });
    expect(await system.shipping.shipment(orderId)).toBeNull();
  });
});
