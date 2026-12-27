// Author: Animesh Kumar Dubey

/**
 * Runs the saga over a real Kafka broker. Skipped unless KAFKA_BOOTSTRAP_SERVERS is set:
 *
 *   KAFKA_BOOTSTRAP_SERVERS=localhost:9092 npm run test:kafka
 *
 * Every test uses its own topic prefix and consumer group prefix, so reruns against the same
 * broker do not see each other's records. Topics are created by the transport's admin client and
 * deleted, with the run's consumer groups, after the file finishes. The database is SQLite in
 * memory here; tests/e2e.integration.test.ts runs Kafka with Postgres and Redis.
 */
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { loadKafkaSettings, type KafkaSettings } from "../src/config.js";
import type { IncomingRecord } from "../src/messaging/kafka/client.js";
import { H } from "../src/messaging/kafka/codec.js";
import { createKafkaJsClient } from "../src/messaging/kafka/kafkajs.js";
import { SqliteStore } from "../src/store/sqlite.js";
import type { Store } from "../src/store/types.js";
import type { OrderSystem } from "../src/system.js";
import { NOTHING, failing, force, held, intercept, letterOf } from "./compensation.scenarios.js";
import { ADDRESS, breakable, deleteKafkaRun, kafkaSecurityEnv, makeKafkaSystem, place, view } from "./helpers.js";

const BOOTSTRAP = process.env.KAFKA_BOOTSTRAP_SERVERS;
const RUN_PREFIX = `it-order-saga-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 6)}`;

function kafkaSettings(name: string): KafkaSettings {
  return {
    ...loadKafkaSettings({ ...kafkaSecurityEnv(), KAFKA_BOOTSTRAP_SERVERS: BOOTSTRAP ?? "", KAFKA_LOG_LEVEL: "error" }),
    topicPrefix: `${RUN_PREFIX}-${name}.`,
    groupPrefix: `${RUN_PREFIX}-${name}`,
    partitions: 3,
    connectionTimeoutMs: 3000,
    requestTimeoutMs: 10_000,
    // A freshly started CI broker can move partition leaders for a few seconds after the topics
    // are created, so the producer gets enough retries to ride that out.
    producerRetries: 8,
  };
}

const systems: OrderSystem[] = [];

async function realSystem(
  name: string,
  options: { store?: Store; maxAttempts?: number; skipCommit?: (consumer: string, record: IncomingRecord) => boolean } = {},
) {
  const kafka = kafkaSettings(name);
  const client = await createKafkaJsClient(kafka);
  const made = await makeKafkaSystem({
    client,
    kafka,
    store: options.store,
    broker: { maxAttempts: options.maxAttempts ?? 5, backoffBaseMs: 50, backoffMaxMs: 200 },
    skipCommit: options.skipCommit,
    log: () => {},
  });
  systems.push(made.system);
  return made;
}

async function waitFor(condition: () => boolean, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error("condition not met in time");
    await new Promise((r) => setTimeout(r, 50));
  }
}

function timeout<T>(promise: Promise<T>, ms: number, what: string): Promise<T> {
  return Promise.race([promise, new Promise<never>((_, reject) => setTimeout(() => reject(new Error(`${what} timed out after ${ms} ms`)), ms))]);
}

describe.skipIf(!BOOTSTRAP)("saga over a real Kafka broker", { timeout: 120_000 }, () => {
  beforeAll(async () => {
    // Fail fast with a clear message when the variable is set but no broker answers.
    const client = await createKafkaJsClient(kafkaSettings("ping"));
    const admin = client.admin();
    await timeout(admin.connect(), 20_000, `connecting to Kafka at ${BOOTSTRAP}`);
    await admin.disconnect();
  }, 30_000);

  afterEach(async () => {
    while (systems.length) await systems.pop()!.stop();
  });

  afterAll(async () => {
    await deleteKafkaRun(kafkaSettings("cleanup"), RUN_PREFIX);
  }, 60_000);

  it("runs several orders to their final states, keyed by order id, with the envelope in headers", async () => {
    const { system, settings } = await realSystem("saga");
    const ids = [
      await place(system, { lines: [{ sku: "TENT-2P", quantity: 1 }] }, "it-1"),
      await place(system, { lines: [{ sku: "STOVE-MINI", quantity: 3 }] }, "it-2"),
      await place(system, { lines: [{ sku: "BAG-20F", quantity: 1 }], paymentToken: "tok_processor_down" }, "it-3"),
      await place(system, { lines: [{ sku: "BOTTLE-1L", quantity: 1 }], note: "Please leave the parcel at the side door" }, "it-4"),
    ];
    await system.drain();
    const states: string[] = [];
    for (const id of ids) states.push((await view(system, id)).saga.state);
    expect(states).toEqual(["COMPLETED", "COMPLETED", "CANCELLED", "COMPLETED"]);
    const kafka = await system.kafka();
    expect(await kafka.pending()).toBe(0);
    expect((await kafka.lag()).every((g) => g.lag === 0)).toBe(true);
    expect(system.consumers.reduce((n, c) => n + c.stats.poison + c.stats.deadLettered, 0)).toBe(0);

    // Read saga.replies back with a separate group and check keys, partitions and headers.
    const topic = `${settings.kafka.topicPrefix}saga.replies`;
    const client = await createKafkaJsClient(settings.kafka);
    const admin = client.admin();
    await admin.connect();
    const total = (await admin.topicOffsets(topic)).reduce((n, p) => n + Number(p.high) - Number(p.low), 0);
    await admin.disconnect();
    const reader = client.consumer(`${settings.kafka.groupPrefix}.reader`);
    const records: IncomingRecord[] = [];
    await reader.connect();
    await reader.subscribe([topic], true);
    await reader.run(async (record) => void records.push(record));
    await waitFor(() => records.length >= total, 60_000);
    await reader.disconnect();

    for (const id of ids) {
      const mine = records.filter((r) => r.key === id);
      expect(mine.length).toBeGreaterThan(0);
      expect(new Set(mine.map((r) => r.partition)).size).toBe(1);
    }
    for (const r of records) {
      expect(r.headers[H.messageId]).toMatch(/^[0-9a-f-]{36}$/);
      expect(r.headers[H.schemaVersion]).toBe("1");
      expect(r.headers[H.traceparent]).toMatch(/^00-[0-9a-f]{32}-[0-9a-f]{16}-01$/);
      expect(r.headers[H.orderId]).toBe(r.key);
    }
    const declined = records.filter((r) => r.key === ids[2]).sort((a, b) => Number(a.offset) - Number(b.offset));
    expect(declined.map((r) => r.headers[H.type])).toEqual([
      "InventoryReserved",
      "PaymentDeclined",
      "IssueDecided",
      "PaymentDeclined",
      "IssueDecided",
      "InventoryReleased",
    ]);
  });

  it("retries, dead-letters a failing command and a poison record, and compensates both orders", async () => {
    const { system } = await realSystem("dlt", { maxAttempts: 2 });
    const outage = await place(system, { shippingAddress: { ...ADDRESS, postalCode: "00000" } }, "it-dlt-1");
    const poisoned = await place(system, { lines: [{ sku: "LAMP-300", quantity: 1 }] }, "it-dlt-2");
    // Replace the second order's first command with a record that breaks its schema.
    system.db.prepare(`UPDATE outbox SET published_at = 1 WHERE type = 'ReserveInventory' AND headers LIKE ?`).run(`%"${poisoned}"%`);
    const kafka = await system.kafka();
    await kafka.start();
    await kafka.send([
      {
        topic: kafka.topic("inventory.commands"),
        messages: [
          {
            key: poisoned,
            value: JSON.stringify({ orderId: poisoned, lines: "one lamp" }),
            headers: { [H.messageId]: `poison-${RUN_PREFIX}`, [H.type]: "ReserveInventory", [H.schemaVersion]: "1", [H.orderId]: poisoned },
          },
        ],
      },
    ]);
    await system.drain();

    expect((await view(system, outage)).saga).toMatchObject({ state: "CANCELLED", cancelReason: "step failed: CreateShipment was dead-lettered" });
    expect((await view(system, poisoned)).saga).toMatchObject({ state: "CANCELLED", cancelReason: "step failed: ReserveInventory was dead-lettered" });
    const letters = await system.broker.deadLetters();
    expect(letters.find((d) => d.type === "CreateShipment")).toMatchObject({
      topic: "shipping.commands",
      attempts: 2,
      lastError: "carrier label service unavailable",
      headers: { poison: "false" },
    });
    expect(letters.find((d) => d.messageId === `poison-${RUN_PREFIX}`)).toMatchObject({ topic: "inventory.commands", attempts: 1, headers: { poison: "true" } });
    expect(system.consumers.find((c) => c.name === "shipping")!.stats).toMatchObject({ retried: 1, deadLettered: 1 });
    expect(system.consumers.find((c) => c.name === "inventory")!.stats.poison).toBe(1);
  });

  it("redelivers a record whose offset was not committed before a restart, and applies it once", async () => {
    const store = SqliteStore.open(":memory:");
    let skipped = 0;
    const first = await realSystem("restart", {
      store,
      skipCommit: (consumer, record) => consumer === "inventory" && record.headers[H.type] === "ReserveInventory" && skipped++ === 0,
    });
    const orderId = await place(first.system, { lines: [{ sku: "BAG-20F", quantity: 3 }] }, "it-restart-1");
    await first.system.start();
    const inventory = () => first.system.consumers.find((c) => c.name === "inventory")!;
    await waitFor(() => inventory().stats.processed === 1, 60_000);
    systems.splice(systems.indexOf(first.system), 1);
    await first.system.stop();
    const free = () => store.inventory.available("BAG-20F");
    expect(await free()).toBe(5);

    const second = await realSystem("restart", { store });
    await second.system.drain();
    expect(second.system.consumers.find((c) => c.name === "inventory")!.stats.duplicates).toBe(1);
    expect(await free()).toBe(5);
    expect((await view(second.system, orderId)).saga.state).toBe("COMPLETED");
    expect(await second.system.payments.authorizations(orderId)).toHaveLength(1);
  });

  it("a shipment that a broker redelivery creates for a cancelled order is cancelled too", async () => {
    const { system } = await realSystem("late", { maxAttempts: 1 });
    const restore = failing(system, "shipping", "CreateShipment");
    const orderId = await place(system, {}, "it-late-1");
    await system.drain();
    expect((await view(system, orderId)).saga.state).toBe("CANCELLED");
    restore();
    const letter = await letterOf(system, "CreateShipment");
    expect(await system.replayDeadLetter(letter.id)).toMatchObject({ ok: false, status: 409 });
    await force(system, letter.id);
    await system.drain();
    expect((await view(system, orderId)).timeline.slice(-3).map((t) => t.type)).toEqual(["ShipmentCreated", "CancelShipment", "ShipmentCancelled"]);
    expect(await held(system, orderId)).toEqual(NOTHING);
    expect((await view(system, orderId)).saga.state).toBe("CANCELLED");
  });

  it("holds records while the database is away, stops at once meanwhile, and finishes after the restart", async () => {
    const { control, store } = breakable();
    const first = await realSystem("outage", { store, maxAttempts: 1 });
    const ids = [await place(first.system, {}, "it-out-1"), await place(first.system, { lines: [{ sku: "BOTTLE-1L", quantity: 1 }] }, "it-out-2")];
    intercept(first.system, "inventory", (original) => async (delivery, hc) => {
      control.down = true;
      return original(delivery, hc);
    });
    await first.system.start();
    await waitFor(() => control.refused > 5, 60_000);
    systems.splice(systems.indexOf(first.system), 1);
    const started = Date.now();
    await first.system.stop();
    expect(Date.now() - started).toBeLessThan(10_000);

    control.down = false;
    const second = await realSystem("outage", { store, maxAttempts: 1 });
    await second.system.drain();
    for (const id of ids) expect((await view(second.system, id)).saga.state).toBe("COMPLETED");
    expect(await second.system.broker.deadLetters()).toEqual([]);
  });
});
