/**
 * Runs the saga over a real Kafka broker. Skipped unless KAFKA_BOOTSTRAP_SERVERS is set:
 *
 *   KAFKA_BOOTSTRAP_SERVERS=localhost:9092 npm run test:kafka
 *
 * Every test uses its own topic prefix and consumer group prefix, so reruns against the same
 * broker do not see each other's records. Topics are created by the transport's admin client.
 */
import { afterEach, beforeAll, describe, expect, it } from "vitest";
import { loadKafkaSettings, type KafkaSettings } from "../src/config.js";
import { openDb, type Db } from "../src/db.js";
import type { IncomingRecord } from "../src/messaging/kafka/client.js";
import { H } from "../src/messaging/kafka/codec.js";
import { createKafkaJsClient } from "../src/messaging/kafka/kafkajs.js";
import type { OrderSystem } from "../src/system.js";
import { ADDRESS, makeKafkaSystem, place } from "./helpers.js";

const BOOTSTRAP = process.env.KAFKA_BOOTSTRAP_SERVERS;
const RUN = `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 6)}`;

function kafkaSettings(name: string): KafkaSettings {
  return {
    ...loadKafkaSettings({ KAFKA_BOOTSTRAP_SERVERS: BOOTSTRAP ?? "", KAFKA_LOG_LEVEL: "error" }),
    topicPrefix: `it-${RUN}-${name}.`,
    groupPrefix: `it-${RUN}-${name}`,
    partitions: 3,
    connectionTimeoutMs: 3000,
    requestTimeoutMs: 10_000,
    producerRetries: 3,
  };
}

const systems: OrderSystem[] = [];

async function realSystem(
  name: string,
  options: { db?: Db; maxAttempts?: number; skipCommit?: (consumer: string, record: IncomingRecord) => boolean } = {},
) {
  const kafka = kafkaSettings(name);
  const client = await createKafkaJsClient(kafka);
  const made = makeKafkaSystem({
    client,
    kafka,
    db: options.db,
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

  it("runs several orders to their final states, keyed by order id, with the envelope in headers", async () => {
    const { system, settings } = await realSystem("saga");
    const ids = [
      place(system, { lines: [{ sku: "TENT-2P", quantity: 1 }] }, "it-1"),
      place(system, { lines: [{ sku: "STOVE-MINI", quantity: 3 }] }, "it-2"),
      place(system, { lines: [{ sku: "BAG-20F", quantity: 1 }], paymentToken: "tok_processor_down" }, "it-3"),
      place(system, { lines: [{ sku: "BOTTLE-1L", quantity: 1 }], note: "Please leave the parcel at the side door" }, "it-4"),
    ];
    await system.drain();
    expect(ids.map((id) => system.orders.getOrder(id)!.saga.state)).toEqual(["COMPLETED", "COMPLETED", "CANCELLED", "COMPLETED"]);
    const kafka = await system.kafka();
    expect(kafka.pending()).toBe(0);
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
    const outage = place(system, { shippingAddress: { ...ADDRESS, postalCode: "00000" } }, "it-dlt-1");
    const poisoned = place(system, { lines: [{ sku: "LAMP-300", quantity: 1 }] }, "it-dlt-2");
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
            headers: { [H.messageId]: `poison-${RUN}`, [H.type]: "ReserveInventory", [H.schemaVersion]: "1", [H.orderId]: poisoned },
          },
        ],
      },
    ]);
    await system.drain();

    expect(system.orders.getOrder(outage)!.saga).toMatchObject({ state: "CANCELLED", cancelReason: "step failed: CreateShipment was dead-lettered" });
    expect(system.orders.getOrder(poisoned)!.saga).toMatchObject({ state: "CANCELLED", cancelReason: "step failed: ReserveInventory was dead-lettered" });
    const letters = system.broker.deadLetters();
    expect(letters.find((d) => d.type === "CreateShipment")).toMatchObject({
      topic: "shipping.commands",
      attempts: 2,
      lastError: "carrier label service unavailable",
      headers: { poison: "false" },
    });
    expect(letters.find((d) => d.messageId === `poison-${RUN}`)).toMatchObject({ topic: "inventory.commands", attempts: 1, headers: { poison: "true" } });
    expect(system.consumers.find((c) => c.name === "shipping")!.stats).toMatchObject({ retried: 1, deadLettered: 1 });
    expect(system.consumers.find((c) => c.name === "inventory")!.stats.poison).toBe(1);
  });

  it("redelivers a record whose offset was not committed before a restart, and applies it once", async () => {
    const db = openDb(":memory:");
    let skipped = 0;
    const first = await realSystem("restart", {
      db,
      skipCommit: (consumer, record) => consumer === "inventory" && record.headers[H.type] === "ReserveInventory" && skipped++ === 0,
    });
    const orderId = place(first.system, { lines: [{ sku: "BAG-20F", quantity: 3 }] }, "it-restart-1");
    await first.system.start();
    const inventory = () => first.system.consumers.find((c) => c.name === "inventory")!;
    await waitFor(() => inventory().stats.processed === 1, 60_000);
    systems.splice(systems.indexOf(first.system), 1);
    await first.system.stop();
    const free = () => Number(db.prepare(`SELECT on_hand - reserved AS free FROM inv_stock WHERE sku = 'BAG-20F'`).get()?.free);
    expect(free()).toBe(5);

    const second = await realSystem("restart", { db });
    await second.system.drain();
    expect(second.system.consumers.find((c) => c.name === "inventory")!.stats.duplicates).toBe(1);
    expect(free()).toBe(5);
    expect(second.system.orders.getOrder(orderId)!.saga.state).toBe("COMPLETED");
    expect(second.system.payments.authorizations(orderId)).toHaveLength(1);
  });
});
