// Tests for the outbox and idempotent consumers under crashes, duplicates,
// retries and dead letters.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from "vitest";
import { TOPICS } from "../src/contracts.js";
import { seededRandom } from "../src/messaging/broker.js";
import { Consumer } from "../src/messaging/consumer.js";
import { SimulatedCrash } from "../src/messaging/outbox.js";
import { makeSystem, place, sagaState, timelineTypes, view } from "./helpers.js";

describe("transactional outbox", () => {
  it("rolls back the state change and the outgoing event together when the handler fails mid-transaction", async () => {
    const { system } = await makeSystem({ broker: { maxAttempts: 1 } });
    const consumer = new Consumer(
      "faulty",
      "test.topic",
      async (_d, hc) => {
        await hc.transact(async ({ repos, emit }) => {
          await repos.inventory.reserve("ord-x", "TENT-2P", 1);
          await emit({ topic: TOPICS.saga, type: "Something", payload: {} });
          throw new Error("crash after write, before commit");
        });
      },
      { store: system.store, broker: system.broker, tracer: system.telemetry.tracer, clock: system.clock },
    );
    await system.broker.publish({ messageId: "x-1", topic: "test.topic", type: "Do", payload: {}, headers: {} });
    await consumer.processOne();
    expect(await system.inventory.available("TENT-2P")).toBe(10);
    expect(await system.inventory.reservedFor("ord-x")).toEqual([]);
    expect(await system.relay.pending()).toBe(0);
    expect(await system.store.processed.count()).toBe(0);
    expect((await system.broker.deadLetters())[0]?.lastError).toBe("crash after write, before commit");
  });

  it("keeps events written before a crash in the outbox until the relay runs", async () => {
    const { system } = await makeSystem();
    const orderId = await place(system);
    // Process "restarts" before the relay ran: nothing was published yet, nothing is lost.
    expect(await system.relay.pending()).toBe(1);
    expect(await system.broker.depth()).toBe(0);
    for (const c of system.consumers) expect(await c.processOne()).toBe(false);
    await system.drain();
    expect(await sagaState(system, orderId)).toBe("COMPLETED");
  });

  it("a crash between publish and mark republishes the message, and consumers apply it once", async () => {
    const { system } = await makeSystem();
    const orderId = await place(system, { lines: [{ sku: "TENT-2P", quantity: 2 }] });
    await expect(system.relay.runOnce({ crashAfterPublish: true })).rejects.toThrow(SimulatedCrash);
    expect(await system.relay.pending()).toBe(1);
    expect(await system.relay.runOnce()).toBe(1); // publishes the same message id again
    expect(await system.broker.depth(TOPICS.inventory)).toBe(2);
    await system.drain();
    expect(await system.inventory.available("TENT-2P")).toBe(8);
    expect((await timelineTypes(system, orderId, "in")).filter((t) => t === "InventoryReserved")).toHaveLength(1);
    expect(await sagaState(system, orderId)).toBe("COMPLETED");
  });
});

describe("idempotent consumers, retries and dead letters", () => {
  it("applies every effect once when every message is delivered twice", async () => {
    const { system, exporter } = await makeSystem({ faults: { duplicateRate: 1, random: seededRandom(1) } });
    const orderId = await place(system, { lines: [{ sku: "BAG-20F", quantity: 3 }] });
    await system.drain();
    const order = await view(system, orderId);
    expect(order.saga.state).toBe("COMPLETED");
    expect(await system.inventory.available("BAG-20F")).toBe(5);
    expect(await system.payments.authorizations(orderId)).toHaveLength(1);
    expect(order.timeline.filter((t) => t.direction === "in")).toHaveLength(3);
    const duplicates = exporter.getFinishedSpans().filter((s) => s.attributes["messaging.duplicate"] === true);
    expect(duplicates.length).toBe(6); // 3 commands + 3 replies, each delivered a second time
  });

  it("recovers from a consumer crash: the leased message becomes visible again after the timeout", async () => {
    const { system, clock } = await makeSystem({ broker: { visibilityTimeoutMs: 5000 } });
    const orderId = await place(system);
    await system.relay.runOnce();
    const leased = await system.broker.receive(TOPICS.inventory);
    expect(leased).not.toBeNull(); // consumer "crashes" without ack or nack
    await system.tick();
    expect(await sagaState(system, orderId)).toBe("RESERVING_INVENTORY");
    clock.advance(5000);
    await system.drain();
    expect(await sagaState(system, orderId)).toBe("COMPLETED");
  });

  it("reaches the same outcomes under injected duplicates and transient failures", async () => {
    const scenarios = [
      { lines: [{ sku: "TENT-2P", quantity: 1 }] },
      { lines: [{ sku: "TENT-2P", quantity: 1 }], paymentToken: "tok_processor_down" },
      { lines: [{ sku: "STOVE-MINI", quantity: 3 }] },
      { lines: [{ sku: "LAMP-150", quantity: 2 }] },
      { lines: [{ sku: "BAG-20F", quantity: 1 }], shippingAddress: { name: "A", street: "1 Elm St", city: "X", postalCode: "123", country: "US" } },
    ];
    const run = async (faults = {}) => {
      const { system } = await makeSystem({ broker: { maxAttempts: 10 }, faults });
      const ids: string[] = [];
      for (const [i, s] of scenarios.entries()) ids.push(await place(system, s, `chaos-${i}`));
      await system.drain();
      const states = [];
      for (const id of ids) states.push(await sagaState(system, id));
      const stock = [];
      for (const sku of ["TENT-2P", "STOVE-MINI", "LAMP-300", "BAG-20F"]) stock.push(await system.inventory.available(sku));
      return { states, stock, deadLetters: (await system.broker.deadLetters()).length };
    };
    const clean = await run();
    const chaotic = await run({ duplicateRate: 0.3, transientFailureRate: 0.3, random: seededRandom(42) });
    expect(clean.states).toEqual(["COMPLETED", "CANCELLED", "COMPLETED", "COMPLETED", "AWAITING_CUSTOMER"]);
    expect(chaotic).toEqual(clean);
  });

  it("dead-letters a step that keeps failing and compensates the saga in reverse order", async () => {
    const { system } = await makeSystem({ broker: { maxAttempts: 3 } });
    const orderId = await place(system, { shippingAddress: { name: "Robin Vale", street: "12 Alder Way", city: "Portland", postalCode: "00000", country: "US" } });
    await system.drain();
    const [letter] = await system.broker.deadLetters();
    expect(letter).toMatchObject({ type: "CreateShipment", attempts: 3, lastError: "carrier label service unavailable" });
    const order = await view(system, orderId);
    expect(order.saga.state).toBe("CANCELLED");
    expect(order.saga.cancelReason).toBe("step failed: CreateShipment was dead-lettered");
    expect((await timelineTypes(system, orderId, "out")).slice(-2)).toEqual(["VoidPayment", "ReleaseInventory"]);
    expect((await system.payments.authorizations(orderId))[0]?.status).toBe("voided");
    expect(await system.inventory.available("TENT-2P")).toBe(10);
  });
});
