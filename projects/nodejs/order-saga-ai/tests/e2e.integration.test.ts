// Author: Animesh Kumar Dubey

/**
 * End to end with every store real: Postgres as the system of record, Redis in front of it and
 * Kafka as the transport. Skipped unless all three are configured:
 *
 *   DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/order_saga \
 *   REDIS_URL=redis://localhost:6379/7 KAFKA_BOOTSTRAP_SERVERS=localhost:9092 npm run test:integration
 *
 * Five orders go in over HTTP: two complete, one is declined by the payment processor (the agent
 * decides, the saga cancels and releases stock), one hits a carrier outage (CreateShipment is
 * dead-lettered, the saga voids the payment and releases stock) and one has an invalid postal
 * code (the agent parks it for the customer). Then the test reads the rows back from Postgres.
 * Tables are truncated first; Kafka topics, consumer groups and Redis keys of the run are deleted
 * afterwards.
 */
import type { FastifyInstance } from "fastify";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { RedisCache } from "../src/cache.js";
import { loadKafkaSettings, loadSettings, readPem, type KafkaSettings } from "../src/config.js";
import { createKafkaJsClient } from "../src/messaging/kafka/kafkajs.js";
import { buildServer } from "../src/server.js";
import { PostgresStore } from "../src/store/postgres.js";
import type { OrderSystem } from "../src/system.js";
import { ADDRESS, deleteKafkaRun, kafkaSecurityEnv, makeKafkaSystem, orderInput } from "./helpers.js";

const DATABASE_URL = process.env.DATABASE_URL;
/** Optional, so the same test runs against a server with a private CA (sslmode=verify-full). */
const DATABASE_CA_CERT = readPem("DATABASE_CA_CERT", process.env.DATABASE_CA_CERT);
const REDIS_URL = process.env.REDIS_URL;
const BOOTSTRAP = process.env.KAFKA_BOOTSTRAP_SERVERS;
const RUN = `it-order-saga-e2e-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 6)}`;
const REDIS_PREFIX = `saga:${RUN}:`;

function kafkaSettings(): KafkaSettings {
  return {
    ...loadKafkaSettings({ ...kafkaSecurityEnv(), KAFKA_BOOTSTRAP_SERVERS: BOOTSTRAP ?? "", KAFKA_LOG_LEVEL: "error" }),
    topicPrefix: `${RUN}.`,
    groupPrefix: RUN,
    partitions: 3,
    connectionTimeoutMs: 3000,
    requestTimeoutMs: 10_000,
    producerRetries: 3,
  };
}

describe.skipIf(!DATABASE_URL || !REDIS_URL || !BOOTSTRAP)("end to end: Postgres, Redis and Kafka", { timeout: 180_000 }, () => {
  let store: PostgresStore;
  let cache: RedisCache;
  let system: OrderSystem | undefined;
  let app: FastifyInstance | undefined;

  beforeAll(async () => {
    store = await PostgresStore.open({ databaseUrl: DATABASE_URL!, ...(DATABASE_CA_CERT ? { caCert: DATABASE_CA_CERT } : {}), poolMax: 10, migrate: true });
    await store.truncateAll();
    cache = await RedisCache.connect({ ...loadSettings({ REDIS_URL, REDIS_KEY_PREFIX: REDIS_PREFIX, REDIS_CA_CERT: process.env.REDIS_CA_CERT }).redis, url: REDIS_URL! });
  }, 30_000);

  afterAll(async () => {
    await app?.close();
    await system?.stop();
    await deleteKafkaRun(kafkaSettings(), RUN).catch((err) => console.warn(`Kafka cleanup failed: ${(err as Error).message}`));
    if (cache) {
      await cache.clearPrefix();
      await cache.close();
    }
    await store?.close();
  }, 60_000);

  it("runs orders through the saga, including a compensation and agent decisions, and leaves the expected rows in Postgres", async () => {
    const kafka = kafkaSettings();
    const made = await makeKafkaSystem({
      client: await createKafkaJsClient(kafka),
      kafka,
      store,
      cache,
      broker: { maxAttempts: 2, backoffBaseMs: 50, backoffMaxMs: 200 },
      log: () => {},
    });
    system = made.system;
    app = buildServer(system);

    const orders = {
      tent: orderInput({ lines: [{ sku: "TENT-2P", quantity: 1 }] }),
      stoves: orderInput({ lines: [{ sku: "STOVE-MINI", quantity: 2 }], note: "Please leave the parcel at the side door" }),
      declined: orderInput({ lines: [{ sku: "BAG-20F", quantity: 2 }], paymentToken: "tok_processor_down" }),
      outage: orderInput({ lines: [{ sku: "LAMP-150", quantity: 1 }], shippingAddress: { ...ADDRESS, postalCode: "00000" } }),
      badPostal: orderInput({ lines: [{ sku: "JACKET-M", quantity: 1 }], shippingAddress: { ...ADDRESS, postalCode: "9720" } }),
    };
    const ids: Record<keyof typeof orders, string> = {} as never;
    for (const [name, input] of Object.entries(orders) as [keyof typeof orders, (typeof orders)[keyof typeof orders]][]) {
      const res = await app.inject({ method: "POST", url: "/orders", headers: { "idempotency-key": `${RUN}-${name}` }, payload: input });
      expect(res.statusCode).toBe(201);
      ids[name] = res.json().orderId;
    }
    // A client retry of the first request is answered from Redis without a second order.
    const retry = await app.inject({ method: "POST", url: "/orders", headers: { "idempotency-key": `${RUN}-tent` }, payload: orders.tent });
    expect(retry.statusCode).toBe(200);
    expect(retry.json().orderId).toBe(ids.tent);

    await system.drain();

    // --- the API view, served through the Redis cache
    const state = async (id: string) => (await app!.inject({ method: "GET", url: `/orders/${id}` })).json().saga;
    expect((await state(ids.tent)).state).toBe("COMPLETED");
    expect((await state(ids.stoves)).state).toBe("COMPLETED");
    expect(await state(ids.declined)).toMatchObject({ state: "CANCELLED" });
    expect(await state(ids.outage)).toMatchObject({ state: "CANCELLED", cancelReason: "step failed: CreateShipment was dead-lettered" });
    expect((await state(ids.badPostal)).state).toBe("AWAITING_CUSTOMER");

    // --- rows in Postgres
    const q = async <T = Record<string, unknown>>(sql: string, params: unknown[] = []) => (await store.pool.query(sql, params)).rows as T[];
    const statuses = Object.fromEntries((await q<{ id: string; status: string }>(`SELECT id, status FROM orders.orders`)).map((r) => [r.id, r.status]));
    expect(Object.keys(statuses)).toHaveLength(5);
    expect(statuses[ids.declined]).toBe("cancelled");
    expect(statuses[ids.outage]).toBe("cancelled");
    expect(await q(`SELECT 1 FROM orders.idempotency_keys`)).toHaveLength(5);

    const sagas = Object.fromEntries((await q<{ order_id: string; state: string }>(`SELECT order_id, state FROM orders.saga_instances`)).map((r) => [r.order_id, r.state]));
    expect(sagas).toEqual({
      [ids.tent]: "COMPLETED",
      [ids.stoves]: "COMPLETED",
      [ids.declined]: "CANCELLED",
      [ids.outage]: "CANCELLED",
      [ids.badPostal]: "AWAITING_CUSTOMER",
    });

    // Compensation for the carrier outage: payment voided, reservation released, no shipment.
    const outageLog = (await q<{ type: string }>(`SELECT type FROM orders.saga_log WHERE order_id = $1 AND direction = 'out' ORDER BY id`, [ids.outage])).map((r) => r.type);
    expect(outageLog.slice(-2)).toEqual(["VoidPayment", "ReleaseInventory"]);
    expect((await q<{ status: string }>(`SELECT status FROM payments.authorizations WHERE order_id = $1`, [ids.outage])).map((r) => r.status)).toEqual(["voided"]);
    for (const id of [ids.declined, ids.outage]) {
      expect(await q(`SELECT 1 FROM inventory.reservations WHERE order_id = $1`, [id])).toHaveLength(0);
      expect(await q(`SELECT 1 FROM shipping.shipments WHERE order_id = $1`, [id])).toHaveLength(0);
    }
    expect(await q(`SELECT sku FROM inventory.stock WHERE reserved > on_hand OR reserved < 0`)).toHaveLength(0);
    const shipped = (await q<{ order_id: string }>(`SELECT order_id FROM shipping.shipments`)).map((r) => r.order_id).sort();
    expect(shipped).toEqual([ids.tent, ids.stoves].sort());

    const [letter] = await q<{ type: string; topic: string; attempts: number }>(`SELECT type, topic, attempts FROM messaging.dead_letters`);
    expect(letter).toEqual({ type: "CreateShipment", topic: "shipping.commands", attempts: 2 });

    // Agent decisions: two for the declined payment, one each for the note, the out-of-stock headlamp
    // and the invalid postal code, all cached in Redis.
    const decisions = await q<{ issue_id: string; order_id: string; action: string }>(
      `SELECT issue_id, order_id, decision->>'action' AS action FROM agent.decisions ORDER BY created_at, issue_id`,
    );
    expect(decisions).toHaveLength(5);
    expect(decisions.filter((d) => d.order_id === ids.declined)).toHaveLength(2);
    expect(decisions.filter((d) => d.order_id === ids.badPostal)).toHaveLength(1);
    expect(decisions.filter((d) => d.order_id === ids.declined).map((d) => d.action)).toEqual(["retry_payment", "cancel_and_refund"]);
    for (const d of decisions) expect(await cache.redis.exists(`${REDIS_PREFIX}decision:${d.issue_id}`)).toBe(1);

    // Messaging: everything relayed through Kafka, consumers recorded what they processed, no
    // database queue rows (Kafka carried the messages).
    expect(await q(`SELECT 1 FROM messaging.outbox WHERE published_at IS NULL`)).toHaveLength(0);
    const count = async (table: string) => Number((await q<{ n: string }>(`SELECT COUNT(*) AS n FROM ${table}`))[0]!.n);
    const outbox = await count("messaging.outbox");
    expect(outbox).toBeGreaterThan(20);
    expect(await count("messaging.processed_messages")).toBeGreaterThanOrEqual(outbox - 1); // the dead-lettered command was never processed
    expect(await q(`SELECT 1 FROM messaging.queue_messages`)).toHaveLength(0);

    const lag = await (await system.kafka()).lag();
    expect(lag.every((g) => g.lag === 0)).toBe(true);
    const health = (await app.inject({ method: "GET", url: "/health" })).json();
    expect(health).toMatchObject({ status: "ok", transport: "kafka", database: "postgres", redis: "ok", outboxPending: 0, deadLetters: 1 });
  });
});
