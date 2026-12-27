// Tests that a cancelled order keeps nothing, on the database queue and on the
// in-memory Kafka client, and that a stale notice cancels nothing.
//
// Author: Animesh Kumar Dubey

import { ROOT_CONTEXT } from "@opentelemetry/api";
import { afterEach, describe, expect, it } from "vitest";
import { TOPICS } from "../src/contracts.js";
import { seededRandom } from "../src/messaging/broker.js";
import { InMemoryKafka } from "../src/messaging/kafka/memory.js";
import { H } from "../src/messaging/kafka/codec.js";
import { SqliteStore } from "../src/store/sqlite.js";
import type { OrderSystem } from "../src/system.js";
import { EFFECT_COMMANDS, NOTHING, chaosRun, compensationScenarios, failing, force, held, letterOf } from "./compensation.scenarios.js";
import { makeKafkaSystem, makeSystem, place, view } from "./helpers.js";

const systems: OrderSystem[] = [];
afterEach(async () => {
  while (systems.length) await systems.pop()!.stop();
});

const track = (made: { system: OrderSystem }) => {
  systems.push(made.system);
  return made.system;
};

describe("a cancelled order keeps nothing (SQLite, database queue)", () => {
  compensationScenarios(async ({ maxAttempts }) => track(await makeSystem({ broker: { maxAttempts } })));

  it("holds under random failures, duplicates and replays (60 seeded runs)", async () => {
    const seen = new Set<string>();
    for (let seed = 1; seed <= 60; seed++) {
      const random = seededRandom(seed);
      const faults = { on: true };
      const { system } = await makeSystem({
        broker: { maxAttempts: 2 },
        faults: {
          random,
          get duplicateRate() {
            return faults.on ? 0.3 : 0;
          },
          get transientFailureRate() {
            return faults.on ? 0.35 : 0;
          },
        },
      });
      for (const s of await chaosRun(system, faults, random)) seen.add(s);
      await system.close();
    }
    expect([...seen].sort()).toEqual(["CANCELLED", "COMPLETED"]);
  }, 60_000);
});

describe("a cancelled order keeps nothing (SQLite, Kafka transport on the in-memory client)", () => {
  compensationScenarios(async ({ maxAttempts }) => track(await makeKafkaSystem({ broker: { maxAttempts } })));

  it("holds under random failures, duplicates and replays (5 runs)", async () => {
    for (let seed = 1; seed <= 5; seed++) {
      const random = seededRandom(seed);
      const faults = { on: true };
      const { system } = await makeKafkaSystem({
        broker: { maxAttempts: 2 },
        faults: {
          random,
          get duplicateRate() {
            return faults.on ? 0.3 : 0;
          },
          get transientFailureRate() {
            return faults.on ? 0.35 : 0;
          },
        },
      });
      await chaosRun(system, faults, random);
      await system.close();
    }
  }, 60_000);

  for (const { command, consumer } of EFFECT_COMMANDS) {
    it(`${command}: a crash after the dead letter was sent and before the commit redelivers it, and the late effect is undone`, async () => {
      const client = new InMemoryKafka();
      const store = SqliteStore.open(":memory:");
      const { system: first } = await makeKafkaSystem({
        client,
        store,
        broker: { maxAttempts: 1 },
        skipCommit: (name, record) => name === consumer && record.headers[H.type] === command,
      });
      failing(first, consumer, command);
      const orderId = await place(first);
      await first.start();
      for (let i = 0; i < 1000 && (await first.saga.load(orderId))!.state !== "CANCELLED"; i++) await new Promise((r) => setTimeout(r, 5));
      await first.stop();
      expect((await view(first, orderId)).saga.state).toBe("CANCELLED");

      const second = track(await makeKafkaSystem({ client, store, broker: { maxAttempts: 1 } }));
      await second.drain();
      expect(second.consumers.find((c) => c.name === consumer)!.stats.processed).toBeGreaterThan(0);
      expect(await held(second, orderId)).toEqual(NOTHING);
      expect((await view(second, orderId)).saga.state).toBe("CANCELLED");
    });
  }
});

describe("dead-letter notices that are not about the awaited command", () => {
  const publish = (system: OrderSystem, orderId: string, commandType: string, messageId?: string) =>
    system.broker.publish({
      messageId: `late-${commandType}-${messageId}`,
      topic: TOPICS.saga,
      type: "StepDeadLettered",
      payload: { orderId, commandType, error: "gave up", ...(messageId ? { messageId } : {}) },
      headers: { orderId },
    });

  async function runUntil(system: OrderSystem, orderId: string, state: string): Promise<void> {
    for (let i = 0; i < 100; i++) {
      if ((await view(system, orderId)).saga.state === state) return;
      await system.relay.runOnce();
      for (const c of system.consumers) {
        if ((await view(system, orderId)).saga.state === state) return;
        await c.processOne();
      }
    }
    throw new Error(`never reached ${state}`);
  }

  it("a late notice for a step that already succeeded does not cancel the order or strand its parcel", async () => {
    const system = track(await makeSystem());
    const orderId = await place(system);
    await runUntil(system, orderId, "CREATING_SHIPMENT");
    await publish(system, orderId, "ReserveInventory");
    await publish(system, orderId, "AuthorizePayment");
    await system.drain();
    const order = await view(system, orderId);
    expect(order.saga.state).toBe("COMPLETED");
    expect((await system.payments.authorizations(orderId)).map((a) => a.status)).toEqual(["authorized"]);
    expect(order.timeline.filter((t) => t.type === "StepDeadLettered").map((t) => t.direction)).toEqual(["ignored", "ignored"]);
  });

  it("a notice about the first ReserveInventory does not cancel an order that waits for the second", async () => {
    const system = track(await makeSystem());
    const orderId = await place(system, { lines: [{ sku: "STOVE-MINI", quantity: 3 }] });
    await runUntil(system, orderId, "RESOLVING_ISSUE");
    await runUntil(system, orderId, "RESERVING_INVENTORY");
    const sent = (await view(system, orderId)).timeline.filter((t) => t.type === "ReserveInventory").map((t) => t.messageId);
    expect(sent).toHaveLength(2);
    await publish(system, orderId, "ReserveInventory", sent[0]);
    await system.drain();
    expect((await view(system, orderId)).saga.state).toBe("COMPLETED");
  });

  it("a command for an order that does not exist is not replayed", async () => {
    const system = track(await makeSystem({ broker: { maxAttempts: 1 } }));
    const restore = failing(system, "inventory", "ReserveInventory");
    await system.broker.publish({
      messageId: "stray-1",
      topic: TOPICS.inventory,
      type: "ReserveInventory",
      payload: { orderId: "ord-none", lines: [{ sku: "TENT-2P", quantity: 1, unitPriceCents: 1 }] },
      headers: { orderId: "ord-none" },
    });
    await system.drain();
    restore();
    expect(await system.replayDeadLetter((await letterOf(system, "ReserveInventory")).id)).toEqual({
      ok: false,
      status: 409,
      error: "not replayed: there is no order for this ReserveInventory",
    });
    expect(await system.replayDeadLetter(999)).toEqual({ ok: false, status: 404, error: "dead letter not found" });
  });
});

describe("a review resolved before the saga has read the decision", () => {
  it("runs the reviewer's action, and the late IssueDecided is ignored", async () => {
    const system = track(await makeSystem({ broker: { maxAttempts: 1 } }));
    const restore = failing(system, "saga", "IssueDecided");
    const orderId = await place(system, { paymentToken: "tok_suspected_fraud" });
    await system.drain();
    restore();
    expect((await view(system, orderId)).saga.state).toBe("RESOLVING_ISSUE");
    const [review] = await system.agent.listReviews("open");
    expect(await system.agent.resolveReview(review!.id, { action: "cancel_and_refund", reviewer: "sam" }, ROOT_CONTEXT)).toMatchObject({ ok: true });
    await system.drain();
    await force(system, (await letterOf(system, "IssueDecided")).id);
    await system.drain();
    const order = await view(system, orderId);
    expect(order.saga.state).toBe("CANCELLED");
    expect(order.timeline.find((t) => t.type === "IssueDecided")).toMatchObject({ direction: "ignored" });
    expect(await system.inventory.available("TENT-2P")).toBe(10);
  });
});
