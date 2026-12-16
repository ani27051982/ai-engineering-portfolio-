import { describe, expect, it } from "vitest";
import { TOPICS } from "../src/contracts.js";
import { seededRandom } from "../src/messaging/broker.js";
import { Consumer } from "../src/messaging/consumer.js";
import { SimulatedCrash } from "../src/messaging/outbox.js";
import { makeSystem, place, timelineTypes } from "./helpers.js";

describe("transactional outbox", () => {
  it("rolls back the state change and the outgoing event together when the handler fails mid-transaction", async () => {
    const { system } = makeSystem({ broker: { maxAttempts: 1 } });
    const consumer = new Consumer(
      "faulty",
      "test.topic",
      (_d, hc) => {
        hc.transact((tx) => {
          system.db.prepare(`UPDATE inv_stock SET reserved = reserved + 1 WHERE sku = 'TENT-2P'`).run();
          tx.emit({ topic: TOPICS.saga, type: "Something", payload: {} });
          throw new Error("crash after write, before commit");
        });
      },
      { db: system.db, broker: system.broker, tracer: system.telemetry.tracer, clock: system.clock },
    );
    system.broker.publish({ messageId: "x-1", topic: "test.topic", type: "Do", payload: {}, headers: {} });
    await consumer.processOne();
    expect(system.inventory.available("TENT-2P")).toBe(10);
    expect(system.relay.pending()).toBe(0);
    expect(system.db.prepare(`SELECT COUNT(*) AS n FROM processed_messages`).get()?.n).toBe(0);
    expect(system.broker.deadLetters()[0]?.lastError).toBe("crash after write, before commit");
  });

  it("keeps events written before a crash in the outbox until the relay runs", async () => {
    const { system } = makeSystem();
    const orderId = place(system);
    // Process "restarts" before the relay ran: nothing was published yet, nothing is lost.
    expect(system.relay.pending()).toBe(1);
    expect(system.broker.depth()).toBe(0);
    for (const c of system.consumers) expect(await c.processOne()).toBe(false);
    await system.drain();
    expect(system.orders.getOrder(orderId)!.saga.state).toBe("COMPLETED");
  });

  it("a crash between publish and mark republishes the message, and consumers apply it once", async () => {
    const { system } = makeSystem();
    const orderId = place(system, { lines: [{ sku: "TENT-2P", quantity: 2 }] });
    expect(() => system.relay.runOnce({ crashAfterPublish: true })).toThrow(SimulatedCrash);
    expect(system.relay.pending()).toBe(1);
    expect(system.relay.runOnce()).toBe(1); // publishes the same message id again
    expect(system.broker.depth(TOPICS.inventory)).toBe(2);
    await system.drain();
    expect(system.inventory.available("TENT-2P")).toBe(8);
    expect(timelineTypes(system, orderId, "in").filter((t) => t === "InventoryReserved")).toHaveLength(1);
    expect(system.orders.getOrder(orderId)!.saga.state).toBe("COMPLETED");
  });
});

describe("idempotent consumers, retries and dead letters", () => {
  it("applies every effect once when every message is delivered twice", async () => {
    const { system, exporter } = makeSystem({ faults: { duplicateRate: 1, random: seededRandom(1) } });
    const orderId = place(system, { lines: [{ sku: "BAG-20F", quantity: 3 }] });
    await system.drain();
    const order = system.orders.getOrder(orderId)!;
    expect(order.saga.state).toBe("COMPLETED");
    expect(system.inventory.available("BAG-20F")).toBe(5);
    expect(system.payments.authorizations(orderId)).toHaveLength(1);
    expect(order.timeline.filter((t) => t.direction === "in")).toHaveLength(3);
    const duplicates = exporter.getFinishedSpans().filter((s) => s.attributes["messaging.duplicate"] === true);
    expect(duplicates.length).toBe(6); // 3 commands + 3 replies, each delivered a second time
  });

  it("recovers from a consumer crash: the leased message becomes visible again after the timeout", async () => {
    const { system, clock } = makeSystem({ broker: { visibilityTimeoutMs: 5000 } });
    const orderId = place(system);
    system.relay.runOnce();
    const leased = system.broker.receive(TOPICS.inventory);
    expect(leased).not.toBeNull(); // consumer "crashes" without ack or nack
    await system.tick();
    expect(system.orders.getOrder(orderId)!.saga.state).toBe("RESERVING_INVENTORY");
    clock.advance(5000);
    await system.drain();
    expect(system.orders.getOrder(orderId)!.saga.state).toBe("COMPLETED");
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
      const { system } = makeSystem({ broker: { maxAttempts: 10 }, faults });
      const ids = scenarios.map((s, i) => place(system, s, `chaos-${i}`));
      await system.drain();
      return {
        states: ids.map((id) => system.orders.getOrder(id)!.saga.state),
        stock: ["TENT-2P", "STOVE-MINI", "LAMP-300", "BAG-20F"].map((sku) => system.inventory.available(sku)),
        deadLetters: system.broker.deadLetters().length,
      };
    };
    const clean = await run();
    const chaotic = await run({ duplicateRate: 0.3, transientFailureRate: 0.3, random: seededRandom(42) });
    expect(clean.states).toEqual(["COMPLETED", "CANCELLED", "COMPLETED", "COMPLETED", "AWAITING_CUSTOMER"]);
    expect(chaotic).toEqual(clean);
  });

  it("dead-letters a step that keeps failing and compensates the saga in reverse order", async () => {
    const { system } = makeSystem({ broker: { maxAttempts: 3 } });
    const orderId = place(system, { shippingAddress: { name: "Robin Vale", street: "12 Alder Way", city: "Portland", postalCode: "00000", country: "US" } });
    await system.drain();
    const [letter] = system.broker.deadLetters();
    expect(letter).toMatchObject({ type: "CreateShipment", attempts: 3, lastError: "carrier label service unavailable" });
    const order = system.orders.getOrder(orderId)!;
    expect(order.saga.state).toBe("CANCELLED");
    expect(order.saga.cancelReason).toBe("step failed: CreateShipment was dead-lettered");
    expect(timelineTypes(system, orderId, "out").slice(-2)).toEqual(["VoidPayment", "ReleaseInventory"]);
    expect(system.payments.authorizations(orderId)[0]?.status).toBe("voided");
    expect(system.inventory.available("TENT-2P")).toBe(10);
  });
});
