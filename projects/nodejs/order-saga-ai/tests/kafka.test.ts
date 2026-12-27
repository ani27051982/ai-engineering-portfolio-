// Tests for the in-memory Kafka client, the message codec and schemas, the
// outbox relay and the saga.
//
// Author: Animesh Kumar Dubey

import { readFileSync, readdirSync } from "node:fs";
import { afterEach, describe, expect, it } from "vitest";
import { loadKafkaSettings, loadSettings } from "../src/config.js";
import type { IncomingRecord } from "../src/messaging/kafka/client.js";
import { H, decodeRecord, encodeMessage } from "../src/messaging/kafka/codec.js";
import { KafkaJsClient, createKafkaJsClient, type KafkaLike } from "../src/messaging/kafka/kafkajs.js";
import { InMemoryKafka, MemoryConsumer } from "../src/messaging/kafka/memory.js";
import { MESSAGE_SCHEMAS, jsonSchemaFor, schemaFileName } from "../src/messaging/schemas.js";
import { buildServer } from "../src/server.js";
import { SqliteStore } from "../src/store/sqlite.js";
import type { OrderSystem } from "../src/system.js";
import { failing } from "./compensation.scenarios.js";
import { ADDRESS, makeKafkaSystem, makeSystem, place, timelineTypes, view } from "./helpers.js";

const systems: OrderSystem[] = [];
afterEach(async () => {
  while (systems.length) await systems.pop()!.stop();
});

async function kafkaSystem(options: Parameters<typeof makeKafkaSystem>[0] = {}) {
  const made = await makeKafkaSystem(options);
  systems.push(made.system);
  return made;
}

async function waitFor(condition: () => boolean, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error("condition not met in time");
    await new Promise((r) => setTimeout(r, 5));
  }
}

const CARRIER_OUTAGE = { ...ADDRESS, postalCode: "00000" };

describe("in-memory Kafka client", () => {
  it("routes every record with the same key to one partition and keeps their order", async () => {
    const kafka = new InMemoryKafka(3);
    const producer = kafka.producer();
    for (let i = 0; i < 30; i++) {
      await producer.send([{ topic: "t", messages: [{ key: `order-${i % 6}`, value: String(i), headers: {} }] }]);
    }
    const records = kafka.records("t");
    for (let k = 0; k < 6; k++) {
      const mine = records.filter((r) => r.key === `order-${k}`);
      expect(new Set(mine.map((r) => r.partition)).size).toBe(1);
      expect(mine.map((r) => Number(r.value))).toEqual([k, k + 6, k + 12, k + 18, k + 24]);
    }
    expect(new Set(records.map((r) => r.partition)).size).toBeGreaterThan(1);
  });

  it("commits only on request and redelivers uncommitted records to the next member of the group", async () => {
    const kafka = new InMemoryKafka(1);
    const producer = kafka.producer();
    await producer.send([{ topic: "t", messages: ["a", "b", "c"].map((v) => ({ key: "k", value: v, headers: {} })) }]);

    const first = kafka.consumer("g");
    const seen: string[] = [];
    await first.subscribe(["t"], true);
    await first.run(async (record) => {
      seen.push(record.value!);
      if (record.value === "a") await first.commit(record.topic, record.partition, String(Number(record.offset) + 1));
    });
    await waitFor(() => seen.length === 3);
    await first.disconnect();
    expect(kafka.committedOffset("g", "t", 0)).toBe(1);

    const second = kafka.consumer("g");
    const again: string[] = [];
    await second.subscribe(["t"], true);
    await second.run(async (record) => {
      again.push(record.value!);
    });
    await waitFor(() => again.length === 2);
    await second.disconnect();
    expect(again).toEqual(["b", "c"]);
  });

  it("splits partitions between members of a group and hands them over on leave", async () => {
    const kafka = new InMemoryKafka(4);
    const a = kafka.consumer("g") as MemoryConsumer;
    const b = kafka.consumer("g") as MemoryConsumer;
    const byMember: Record<string, Set<number>> = { a: new Set(), b: new Set() };
    for (const [name, c] of [["a", a], ["b", b]] as const) {
      await c.subscribe(["t"], true);
      await c.run(async (r) => {
        byMember[name]!.add(r.partition);
        await c.commit(r.topic, r.partition, String(Number(r.offset) + 1));
      });
    }
    const producer = kafka.producer();
    for (let i = 0; i < 40; i++) await producer.send([{ topic: "t", messages: [{ key: `k${i}`, value: "x", headers: {} }] }]);
    await waitFor(() => byMember.a!.size + byMember.b!.size === 4);
    expect([...byMember.a!].some((p) => byMember.b!.has(p))).toBe(false);

    await b.disconnect();
    byMember.a!.clear();
    for (let i = 0; i < 40; i++) await producer.send([{ topic: "t", messages: [{ key: `k${i}`, value: "y", headers: {} }] }]);
    await waitFor(() => byMember.a!.size === 4);
    await a.disconnect();
  });
});

describe("message codec and schemas", () => {
  it("maps a message to a record keyed by order id with the envelope in headers, and back", () => {
    const record = encodeMessage({
      messageId: "m-1",
      topic: "inventory.commands",
      type: "ReserveInventory",
      payload: { orderId: "ord-1", lines: [{ sku: "TENT-2P", quantity: 1, unitPriceCents: 18900 }] },
      headers: { orderId: "ord-1", traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", causationId: "m-0" },
    });
    expect(record.key).toBe("ord-1");
    expect(record.headers).toEqual({
      "message-id": "m-1",
      "message-type": "ReserveInventory",
      "schema-version": "1",
      "content-type": "application/json",
      traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
      "order-id": "ord-1",
      "causation-id": "m-0",
    });
    const incoming: IncomingRecord = { topic: "p.inventory.commands", partition: 2, offset: "7", timestamp: "0", ...record };
    const decoded = decodeRecord(incoming, "inventory.commands");
    expect(decoded).toMatchObject({
      ok: true,
      delivery: { messageId: "m-1", topic: "inventory.commands", type: "ReserveInventory", attempts: 1, headers: { orderId: "ord-1", causationId: "m-0" } },
    });
    expect(decodeRecord({ ...incoming, headers: { ...incoming.headers, [H.attempt]: "3" } }, "x")).toMatchObject({ delivery: { attempts: 3 } });
  });

  it("rejects poison records: missing headers, bad JSON, unknown type, unknown version, invalid payload", () => {
    const base: IncomingRecord = {
      topic: "t",
      partition: 0,
      offset: "0",
      timestamp: "0",
      key: "ord-1",
      value: JSON.stringify({ orderId: "ord-1" }),
      headers: { [H.messageId]: "m-1", [H.type]: "InventoryReserved", [H.schemaVersion]: "1" },
    };
    expect(decodeRecord(base, "saga.replies").ok).toBe(true);
    const error = (r: Partial<IncomingRecord>) => {
      const d = decodeRecord({ ...base, ...r }, "saga.replies");
      return d.ok ? null : d.error;
    };
    expect(error({ headers: { [H.type]: "InventoryReserved" } })).toBe("missing message-id header");
    expect(error({ value: "{not json" })).toBe("value is not valid JSON");
    expect(error({ headers: { ...base.headers, [H.type]: "Mystery" } })).toBe("unknown message type Mystery");
    expect(error({ headers: { ...base.headers, [H.schemaVersion]: "2" } })).toBe("unsupported schema version 2 for InventoryReserved (supported: 1)");
    expect(error({ value: JSON.stringify({ orderId: "" }) })).toMatch(/^InventoryReserved v1 failed schema validation at orderId/);
  });

  it("keeps one committed JSON Schema file per message type, identical to what the code generates", () => {
    const files = readdirSync("schemas").sort();
    expect(files).toEqual(Object.keys(MESSAGE_SCHEMAS).map((t) => schemaFileName(t)).sort());
    for (const type of Object.keys(MESSAGE_SCHEMAS)) {
      expect(JSON.parse(readFileSync(`schemas/${schemaFileName(type)}`, "utf8")), type).toEqual(jsonSchemaFor(type));
    }
  });
});

describe("outbox relay to Kafka", () => {
  it("marks outbox rows published only after the broker acknowledged them, and keeps accepting orders while it is down", async () => {
    const { system, client } = await kafkaSystem();
    const memory = client as InMemoryKafka;
    memory.available = false;
    const app = buildServer(system);
    const res = await app.inject({
      method: "POST",
      url: "/orders",
      headers: { "idempotency-key": "down-1" },
      payload: { customerId: "c-1", lines: [{ sku: "TENT-2P", quantity: 1 }], paymentToken: "tok_ok", shippingAddress: ADDRESS },
    });
    expect(res.statusCode).toBe(201);
    const kafka = await system.kafka();
    await expect(kafka.relayOnce()).rejects.toThrow("in-memory broker unavailable");
    expect(await kafka.pending()).toBe(1);

    memory.available = true;
    await system.drain();
    expect((await view(system, res.json().orderId)).saga.state).toBe("COMPLETED");
    expect(await kafka.pending()).toBe(0);
    await app.close();
  });

  it("a crash between the broker ack and marking the row sends the same message id again, and the consumer applies it once", async () => {
    const { system, client } = await kafkaSystem();
    const orderId = await place(system, { lines: [{ sku: "TENT-2P", quantity: 2 }] });
    const kafka = await system.kafka();
    await expect(kafka.relayOnce({ crashAfterSend: true })).rejects.toThrow("simulated crash");
    await kafka.start();
    await system.drain();
    const reserves = (client as InMemoryKafka).records("inventory.commands").filter((r) => r.headers[H.type] === "ReserveInventory");
    expect(reserves).toHaveLength(2);
    expect(reserves[0]!.headers[H.messageId]).toBe(reserves[1]!.headers[H.messageId]);
    expect(system.consumers.find((c) => c.name === "inventory")!.stats.duplicates).toBe(1);
    expect(await system.inventory.available("TENT-2P")).toBe(8);
    expect((await view(system, orderId)).saga.state).toBe("COMPLETED");
  });

  it("rejects a payload that fails its schema on produce and parks it on the dead-letter topic", async () => {
    const { system, client } = await kafkaSystem();
    const { writeOutbox } = await import("../src/messaging/outbox.js");
    await system.store.transaction((tx) =>
      writeOutbox(tx, system.clock, { topic: "payments.commands", type: "AuthorizePayment", payload: { orderId: "ord-x", amountCents: -5 }, headers: { orderId: "ord-x" } }),
    );
    const kafka = await system.kafka();
    await system.drain();
    const memory = client as InMemoryKafka;
    expect(memory.records("payments.commands")).toHaveLength(0);
    const [letter] = memory.records("dead-letters");
    expect(letter!.headers).toMatchObject({ [H.poison]: "true", [H.consumerGroup]: "outbox-relay", [H.originalTopic]: "payments.commands" });
    expect(letter!.headers[H.error]).toMatch(/^rejected on produce: AuthorizePayment v1 failed schema validation at amountCents/);
    expect(kafka.relayStats.rejectedOnProduce).toBe(1);
    // The oldest letter; the notice about it follows, because no saga exists for ord-x.
    expect((await system.broker.deadLetters()).at(-1)).toMatchObject({ type: "AuthorizePayment", topic: "payments.commands", attempts: 0 });
  });
});

describe("saga over the Kafka transport (in-memory client)", () => {
  it("reaches the same final states as the SQLite queue, with one partition per order on each topic", async () => {
    const scenarios = [
      { lines: [{ sku: "TENT-2P", quantity: 1 }] },
      { lines: [{ sku: "BAG-20F", quantity: 1 }], paymentToken: "tok_processor_down" },
      { lines: [{ sku: "STOVE-MINI", quantity: 3 }] },
      { lines: [{ sku: "LAMP-150", quantity: 2 }] },
      { lines: [{ sku: "JACKET-M", quantity: 1 }], shippingAddress: { ...ADDRESS, postalCode: "9720" } },
      { lines: [{ sku: "BOTTLE-1L", quantity: 1 }], note: "Please leave the parcel at the side door" },
      { lines: [{ sku: "TENT-2P", quantity: 1 }], paymentToken: "tok_processor_flaky" },
    ];
    const { system: sqlite } = await makeSystem();
    const sqliteIds: string[] = [];
    for (const [i, s] of scenarios.entries()) sqliteIds.push(await place(sqlite, s, `s-${i}`));
    await sqlite.drain();

    const { system, client } = await kafkaSystem();
    const ids: string[] = [];
    for (const [i, s] of scenarios.entries()) ids.push(await place(system, s, `k-${i}`));
    await system.drain();

    const states = async (sys: OrderSystem, list: string[]) => {
      const out: string[] = [];
      for (const id of list) out.push((await view(sys, id)).saga.state);
      return out;
    };
    expect(await states(system, ids)).toEqual(await states(sqlite, sqliteIds));
    expect(await states(system, ids)).toEqual(["COMPLETED", "CANCELLED", "COMPLETED", "COMPLETED", "AWAITING_CUSTOMER", "COMPLETED", "COMPLETED"]);
    expect(system.consumers.reduce((n, c) => n + c.stats.poison + c.stats.deadLettered, 0)).toBe(0);

    const memory = client as InMemoryKafka;
    for (const topic of ["inventory.commands", "payments.commands", "saga.replies"]) {
      for (const id of ids) {
        const mine = memory.records(topic).filter((r) => r.key === id);
        expect(new Set(mine.map((r) => r.partition)).size).toBeLessThanOrEqual(1);
      }
    }
    const replies = memory.records("saga.replies").filter((r) => r.key === ids[1]).map((r) => r.headers[H.type]);
    expect(replies).toEqual(["InventoryReserved", "PaymentDeclined", "IssueDecided", "PaymentDeclined", "IssueDecided", "InventoryReleased"]);
    await sqlite.close();
  });

  it("retries through the consumer's retry topic with backoff, then dead-letters with the error and origin in headers and compensates", async () => {
    const { system, client } = await kafkaSystem({ broker: { maxAttempts: 3 } });
    const orderId = await place(system, { shippingAddress: CARRIER_OUTAGE });
    await system.drain();
    const memory = client as InMemoryKafka;

    const retries = memory.records("shipping.retry");
    expect(retries.map((r) => r.headers[H.attempt])).toEqual(["2", "3"]);
    expect(retries.every((r) => Number(r.headers[H.retryAt]) > 0 && r.headers[H.lastError] === "carrier label service unavailable")).toBe(true);
    const original = memory.records("shipping.commands")[0]!;
    const [letter] = memory.records("dead-letters");
    expect(letter!.key).toBe(orderId);
    expect(letter!.headers).toMatchObject({
      [H.type]: "CreateShipment",
      [H.error]: "carrier label service unavailable",
      [H.attempts]: "3",
      [H.originalTopic]: "shipping.commands",
      [H.originalPartition]: String(original.partition),
      [H.originalOffset]: original.offset,
      [H.consumerGroup]: "order-saga.shipping.retry",
      [H.poison]: "false",
    });
    expect(letter!.headers[H.attempt]).toBeUndefined();

    const order = await view(system, orderId);
    expect(order.saga.state).toBe("CANCELLED");
    expect((await timelineTypes(system, orderId, "out")).slice(-2)).toEqual(["VoidPayment", "ReleaseInventory"]);
    expect(system.consumers.find((c) => c.name === "shipping")!.stats).toMatchObject({ retried: 2, deadLettered: 1 });

    const app = buildServer(system);
    const [stored] = (await app.inject({ method: "GET", url: "/dead-letters" })).json().deadLetters;
    expect(stored).toMatchObject({ type: "CreateShipment", topic: "shipping.commands", attempts: 3, lastError: "carrier label service unavailable" });
    // The order is cancelled, so its shipment is not created after all.
    expect((await app.inject({ method: "POST", url: `/dead-letters/${stored.id}/replay` })).statusCode).toBe(409);
    expect(memory.records("shipping.commands")).toHaveLength(1);
    await app.close();
  });

  it("replays a dead-lettered reply over HTTP once, as the record it was", async () => {
    const { system, client } = await kafkaSystem({ broker: { maxAttempts: 1 } });
    const restore = failing(system, "saga", "InventoryReserved");
    const orderId = await place(system);
    await system.drain();
    restore();
    const memory = client as InMemoryKafka;
    const app = buildServer(system);
    const [stored] = (await app.inject({ method: "GET", url: "/dead-letters" })).json().deadLetters;
    expect((await app.inject({ method: "POST", url: `/dead-letters/${stored.id}/replay` })).statusCode).toBe(200);
    expect((await app.inject({ method: "POST", url: `/dead-letters/${stored.id}/replay` })).statusCode).toBe(409);
    await system.drain();
    const [original, again] = memory.records("saga.replies").filter((r) => r.headers[H.type] === "InventoryReserved");
    expect(again).toMatchObject({ key: original!.key, value: original!.value, partition: original!.partition });
    expect(again!.headers).toEqual(original!.headers);
    expect((await view(system, orderId)).saga.state).toBe("COMPLETED");
    await app.close();
  });

  it("replays a record it could not read unchanged: its schema version, text that is not JSON, and text no database can store", async () => {
    const { system, client } = await kafkaSystem();
    const memory = client as InMemoryKafka;
    const kafka = await system.kafka();
    const headers = { [H.type]: "InventoryReserved", [H.orderId]: "ord-1" };
    const records = [
      { key: "ord-1", value: JSON.stringify({ orderId: "ord-1" }), headers: { ...headers, [H.messageId]: "v2", [H.schemaVersion]: "2" } },
      { key: "ord-1", value: "{not json", headers: { ...headers, [H.messageId]: "text", [H.schemaVersion]: "1" } },
      { key: "ord-1", value: '"plain JSON text"', headers: { ...headers, [H.messageId]: "string", [H.schemaVersion]: "1" } },
      { key: "ord-1", value: '{"orderId":"ord-1\\u0000"}', headers: { ...headers, [H.messageId]: "nul", [H.schemaVersion]: "1" } },
    ];
    await kafka.send([{ topic: "saga.replies", messages: records }]);
    await system.drain();
    const letters = await system.broker.deadLetters();
    expect(letters).toHaveLength(4);
    for (const d of letters) expect(await system.replayDeadLetter(d.id)).toEqual({ ok: true });
    const all = memory.records("saga.replies");
    expect(all).toHaveLength(8);
    for (const sent of records) {
      const [first, second] = all.filter((r) => r.headers[H.messageId] === sent.headers[H.messageId]);
      expect(second!.value, sent.headers[H.messageId]).toBe(first!.value);
      expect(second!.headers[H.schemaVersion]).toBe(first!.headers[H.schemaVersion]);
    }
    // Version 2 is refused again instead of being read as version 1.
    await system.drain();
    expect((await system.broker.deadLetters()).filter((d) => d.lastError?.includes("unsupported schema version 2"))).toHaveLength(2);
  });

  it("records a dead letter whose attempt count or time is no usable number, on a main, retry or dead-letter topic", async () => {
    const { system } = await kafkaSystem();
    const kafka = await system.kafka();
    const bad = ["1.5", "99999999999", "Infinity", "-1", "many"];
    const headers = (id: string) => ({ [H.messageId]: id, [H.type]: "InventoryReserved" });
    const before = Date.now();
    await kafka.send([
      { topic: "saga.replies", messages: [...bad, "7"].map((n) => ({ key: "k", value: "{not json", headers: { ...headers(`poison ${n}`), [H.attempt]: n } })) },
      { topic: "saga.retry", messages: ["Infinity", "9".repeat(15)].map((n) => ({ key: "k", value: "{not json", headers: { ...headers(`retry ${n}`), [H.originalTopic]: "saga.replies", [H.retryAt]: n } })) },
      { topic: "dead-letters", messages: bad.map((n) => ({ key: "k", value: "{}", headers: { ...headers(`direct ${n}`), [H.originalTopic]: "saga.replies", [H.attempts]: n, [H.deadLetteredAt]: n === "99999999999" ? "9".repeat(17) : n } })) },
    ]);
    await system.drain();
    const letters = await system.broker.deadLetters();
    const attempts = Object.fromEntries(letters.map((d) => [d.messageId, d.attempts]));
    expect(attempts).toEqual({ ...Object.fromEntries(bad.flatMap((n) => [[`poison ${n}`, 1], [`direct ${n}`, 0]])), "poison 7": 7, "retry Infinity": 1, [`retry ${"9".repeat(15)}`]: 1 });
    for (const d of letters) expect(d.deadAt, d.messageId).toBeGreaterThanOrEqual(before);
    for (const d of letters) expect(d.deadAt, d.messageId).toBeLessThanOrEqual(Date.now());
  });

  it("sends a poison record straight to the dead-letter topic without retries, and the saga compensates", async () => {
    const { system, client } = await kafkaSystem();
    const orderId = await place(system);
    const kafka = await system.kafka();
    // Take the real command out of the outbox and put a broken one in its place.
    system.db.prepare(`UPDATE outbox SET published_at = 1`).run();
    await kafka.start();
    await kafka.send([
      {
        topic: "inventory.commands",
        messages: [{ key: orderId, value: JSON.stringify({ orderId, lines: "three tents" }), headers: { [H.messageId]: "bad-1", [H.type]: "ReserveInventory", [H.schemaVersion]: "1", [H.orderId]: orderId } }],
      },
    ]);
    await system.drain();
    const memory = client as InMemoryKafka;
    expect(memory.records("inventory.retry")).toHaveLength(0);
    const [letter] = memory.records("dead-letters");
    expect(letter!.headers).toMatchObject({ [H.poison]: "true", [H.attempts]: "1", [H.consumerGroup]: "order-saga.inventory" });
    expect(letter!.headers[H.error]).toMatch(/^poison message: ReserveInventory v1 failed schema validation at lines/);
    expect(system.consumers.find((c) => c.name === "inventory")!.stats.poison).toBe(1);
    expect((await view(system, orderId)).saga).toMatchObject({ state: "CANCELLED", cancelReason: "step failed: ReserveInventory was dead-lettered" });
  });

  it("commits an offset only after the handler's transaction: a restart before the commit redelivers, and the effect happens once", async () => {
    const memory = new InMemoryKafka();
    const store = SqliteStore.open(":memory:");
    let skipped = 0;
    const { system: first } = await makeKafkaSystem({
      client: memory,
      store,
      skipCommit: (consumer, record) => consumer === "inventory" && record.headers[H.type] === "ReserveInventory" && skipped++ === 0,
    });
    const orderId = await place(first, { lines: [{ sku: "BAG-20F", quantity: 3 }] });
    await first.start();
    await waitFor(() => first.consumers.find((c) => c.name === "inventory")!.stats.processed === 1);
    expect(memory.committedOffset("order-saga.inventory", "inventory.commands", memory.records("inventory.commands")[0]!.partition)).toBeUndefined();
    await first.stop();
    expect(await first.inventory.available("BAG-20F")).toBe(5);

    // Same database, same groups: the uncommitted record comes back and is skipped as a duplicate.
    const { system: second } = await makeKafkaSystem({ client: memory, store });
    systems.push(second);
    await second.drain();
    expect(second.consumers.find((c) => c.name === "inventory")!.stats.duplicates).toBe(1);
    expect(await second.inventory.available("BAG-20F")).toBe(5);
    expect((await view(second, orderId)).saga.state).toBe("COMPLETED");
    expect(await second.payments.authorizations(orderId)).toHaveLength(1);
  });

  it("does not commit when the retry record cannot be produced, so the record is delivered again", async () => {
    const { system, client } = await kafkaSystem({ log: () => {} });
    const memory = client as InMemoryKafka;
    const kafka = await system.kafka();
    let calls = 0;
    const shipping = system.consumers.find((c) => c.name === "shipping")!;
    const original = (shipping as unknown as { handler: (...a: unknown[]) => unknown }).handler;
    (shipping as unknown as { handler: (...a: unknown[]) => unknown }).handler = (...args: unknown[]) => {
      calls++;
      if (calls === 1) {
        memory.available = false; // the broker goes away just as the handler fails
        throw new Error("label printer jammed");
      }
      memory.available = true;
      return original(...args);
    };
    const orderId = await place(system);
    await kafka.start();
    await system.drain();
    expect(calls).toBe(2);
    expect(memory.records("shipping.retry")).toHaveLength(0);
    expect(shipping.stats).toMatchObject({ processed: 1, retried: 0, deadLettered: 0 });
    expect((await view(system, orderId)).saga.state).toBe("COMPLETED");
  });

  it("reports per-consumer counters and consumer lag on GET /messaging/stats and the transport on /health", async () => {
    const { system } = await kafkaSystem({ broker: { maxAttempts: 2 } });
    await place(system, { shippingAddress: CARRIER_OUTAGE });
    await system.drain();
    const app = buildServer(system);
    const stats = (await app.inject({ method: "GET", url: "/messaging/stats" })).json();
    expect(stats.transport).toBe("kafka");
    expect(stats.consumers.find((c: { name: string }) => c.name === "shipping")).toMatchObject({ processed: 0, retried: 1, deadLettered: 1, poison: 0 });
    expect(stats.deadLetterRecorder).toEqual({ recorded: 1, duplicates: 0 });
    expect(stats.relay.pending).toBe(0);
    expect(stats.lag).toHaveLength(11);
    expect(stats.lag.map((g: { group: string }) => g.group)).toContain("order-saga.shipping.retry");
    expect(stats.lag.every((g: { lag: number }) => g.lag === 0)).toBe(true);
    const health = (await app.inject({ method: "GET", url: "/health" })).json();
    expect(health).toMatchObject({ transport: "kafka", queueDepth: 0, outboxPending: 0, deadLetters: 1 });
    await app.close();

    const sqlite = await makeSystem();
    const sqliteApp = buildServer(sqlite.system);
    await place(sqlite.system);
    await sqlite.system.relay.runOnce();
    const sqliteStats = (await sqliteApp.inject({ method: "GET", url: "/messaging/stats" })).json();
    expect(sqliteStats.transport).toBe("queue");
    expect(sqliteStats.lag.find((g: { group: string }) => g.group === "inventory").lag).toBe(1);
    await sqliteApp.close();
  });
});

describe("an API process on Kafka, which runs no consumers", () => {
  it("reports the lag of all 11 groups and no consumer counters, and null when the broker is gone", async () => {
    const { system, client, settings } = await kafkaSystem();
    settings.role = "api";
    const memory = client as InMemoryKafka;
    await place(system);
    await (await system.kafka()).relayOnce();
    const app = buildServer(system);
    const stats = (await app.inject({ method: "GET", url: "/messaging/stats" })).json();
    expect(stats.consumers).toEqual([]);
    expect(stats.relay).toEqual({ pending: 0 });
    expect(stats.deadLetterRecorder).toBeUndefined();
    expect(stats.lag).toHaveLength(11);
    expect(stats.lag.find((g: { group: string }) => g.group === "order-saga.inventory")).toMatchObject({ topic: "inventory.commands", lag: 1 });
    expect((await app.inject({ method: "GET", url: "/health" })).json()).toMatchObject({ queueDepth: 1 });
    memory.available = false;
    expect((await app.inject({ method: "GET", url: "/health" })).json()).toMatchObject({ status: "ok", queueDepth: null });
    expect((await app.inject({ method: "GET", url: "/messaging/stats" })).json()).toMatchObject({ lag: null, lagError: "in-memory broker unavailable" });
    await app.close();
  });

  it("disconnects its producer and admin client on stop, and publishes nothing on the way out", async () => {
    const memory = new InMemoryKafka();
    const { system } = await makeKafkaSystem({ client: memory });
    const disconnected: string[] = [];
    const watch = <T extends { disconnect(): Promise<void> }>(name: string, port: T): T => {
      const original = port.disconnect.bind(port);
      port.disconnect = async () => {
        disconnected.push(name);
        await original();
      };
      return port;
    };
    const { producer, admin } = { producer: memory.producer.bind(memory), admin: memory.admin.bind(memory) };
    memory.producer = () => watch("producer", producer());
    memory.admin = () => watch("admin", admin());
    const kafka = await system.kafka();
    await kafka.lag();
    await kafka.relayOnce();
    await kafka.send([{ topic: "saga.replies", messages: [] }]);
    await place(system);
    await system.stop();
    expect(disconnected).toEqual(["producer", "admin"]);
    expect(await kafka.pending()).toBe(1);
  });

  it("does not wait for an admin client that is still connecting when it stops", async () => {
    const memory = new InMemoryKafka();
    const { system } = await makeKafkaSystem({ client: memory });
    const admin = memory.admin();
    admin.connect = () => new Promise(() => {}); // a broker that never answers
    memory.admin = () => admin;
    await expect((await system.kafka()).lag(20)).rejects.toThrow("reading the consumer lag timed out");
    const started = Date.now();
    await system.stop();
    expect(Date.now() - started).toBeLessThan(3500);
  });
});

describe("kafkajs adapter", () => {
  function fakeKafkaJs() {
    const calls: Record<string, unknown> = {};
    const kafka = {
      producer: (config: unknown) => {
        calls.producerConfig = config;
        return {
          connect: async () => {},
          disconnect: async () => {},
          sendBatch: async (batch: unknown) => {
            calls.sendBatch = batch;
            return [{ topicName: "inventory.commands", partition: 2, errorCode: 0, baseOffset: "41" }];
          },
        };
      },
      consumer: (config: unknown) => {
        calls.consumerConfig = config;
        return {
          connect: async () => {},
          disconnect: async () => {},
          subscribe: async (s: unknown) => void (calls.subscribe = s),
          run: async (r: unknown) => void (calls.run = r),
          commitOffsets: async (o: unknown) => void (calls.commit = o),
        };
      },
      admin: () => ({
        connect: async () => {},
        disconnect: async () => {},
        listTopics: async () => ["saga.replies"],
        createTopics: async (o: unknown) => void (calls.createTopics = o),
        fetchTopicOffsets: async () => [{ partition: 0, offset: "9", high: "9", low: "2" }],
        fetchOffsets: async () => [{ topic: "saga.replies", partitions: [{ partition: 0, offset: "7", metadata: null }] }],
      }),
    };
    return { kafka: kafka as unknown as KafkaLike, calls };
  }

  it("creates an idempotent producer and sends with acks=all, key, value and headers", async () => {
    const { kafka, calls } = fakeKafkaJs();
    const producer = new KafkaJsClient(kafka, { producerRetries: 5 }).producer();
    expect(calls.producerConfig).toEqual({ idempotent: true, maxInFlightRequests: 1, allowAutoTopicCreation: false, retry: { retries: 5 } });
    const acks = await producer.send([{ topic: "inventory.commands", messages: [{ key: "ord-1", value: "{}", headers: { "message-id": "m-1" } }] }]);
    expect(calls.sendBatch).toEqual({
      acks: -1,
      topicMessages: [{ topic: "inventory.commands", messages: [{ key: "ord-1", value: "{}", headers: { "message-id": "m-1" } }] }],
    });
    expect(acks).toEqual([{ topic: "inventory.commands", partition: 2, baseOffset: "41" }]);
  });

  it("consumes with auto-commit off, decodes Buffers, commits explicit offsets and maps admin offsets", async () => {
    const { kafka, calls } = fakeKafkaJs();
    const client = new KafkaJsClient(kafka, { producerRetries: 5 });
    const consumer = client.consumer("order-saga.inventory");
    expect(calls.consumerConfig).toMatchObject({ groupId: "order-saga.inventory", allowAutoTopicCreation: false });
    await consumer.subscribe(["inventory.commands"], true);
    expect(calls.subscribe).toEqual({ topics: ["inventory.commands"], fromBeginning: true });
    const received: IncomingRecord[] = [];
    await consumer.run(async (record) => void received.push(record));
    const run = calls.run as { autoCommit: boolean; eachMessage: (p: unknown) => Promise<void> };
    expect(run.autoCommit).toBe(false);
    await run.eachMessage({
      topic: "inventory.commands",
      partition: 1,
      message: { key: Buffer.from("ord-1"), value: Buffer.from('{"a":1}'), offset: "7", timestamp: "5", headers: { "message-id": Buffer.from("m-1"), multi: [Buffer.from("x"), Buffer.from("y")] } },
      heartbeat: async () => {},
      pause: () => () => {},
    });
    expect(received).toEqual([
      { topic: "inventory.commands", partition: 1, offset: "7", key: "ord-1", value: '{"a":1}', headers: { "message-id": "m-1", multi: "x" }, timestamp: "5" },
    ]);
    await consumer.commit("inventory.commands", 1, "8");
    expect(calls.commit).toEqual([{ topic: "inventory.commands", partition: 1, offset: "8" }]);

    const admin = client.admin();
    await admin.createTopics([
      { topic: "saga.replies", numPartitions: 3, replicationFactor: 1 },
      { topic: "dead-letters", numPartitions: 3, replicationFactor: 1 },
    ]);
    expect(calls.createTopics).toEqual({ waitForLeaders: true, topics: [{ topic: "dead-letters", numPartitions: 3, replicationFactor: 1 }] });
    expect(await admin.topicOffsets("saga.replies")).toEqual([{ partition: 0, low: "2", high: "9" }]);
    expect(await admin.groupOffsets("g", ["saga.replies"])).toEqual([{ topic: "saga.replies", partition: 0, offset: "7" }]);
  });

  it("loads kafkajs only on demand and builds a client without connecting", async () => {
    const client = await createKafkaJsClient(loadKafkaSettings({ KAFKA_BOOTSTRAP_SERVERS: "127.0.0.1:9", KAFKA_LOG_LEVEL: "nothing" }));
    expect(client.name).toBe("kafkajs");
    expect(client.producer()).toBeDefined();
  });
});

describe("Kafka settings", () => {
  it("defaults to the database queue transport and requires bootstrap servers for kafka", () => {
    expect(loadSettings({}).transport).toBe("queue");
    expect(loadSettings({ MESSAGE_TRANSPORT: "sqlite" }).transport).toBe("queue");
    expect(() => loadSettings({ MESSAGE_TRANSPORT: "kafka" })).toThrow(/KAFKA_BOOTSTRAP_SERVERS/);
    expect(() => loadSettings({ MESSAGE_TRANSPORT: "rabbit" })).toThrow(/queue or kafka/);
    const s = loadSettings({ MESSAGE_TRANSPORT: "kafka", KAFKA_BOOTSTRAP_SERVERS: "a:9092, b:9092", KAFKA_TOPIC_PREFIX: "it.", KAFKA_PARTITIONS: "6" });
    expect(s.kafka).toMatchObject({ bootstrapServers: ["a:9092", "b:9092"], topicPrefix: "it.", partitions: 6, groupPrefix: "order-saga", deadLetterTopic: "dead-letters", createTopics: true });
  });
});

