// Author: Animesh Kumar Dubey

/**
 * Runs the three Redis uses against a real Redis. Skipped unless REDIS_URL is set:
 *
 *   REDIS_URL=redis://localhost:6379/7 npm run test:integration
 *
 * The database is SQLite in memory here, so this file needs only Redis. Each run writes under its
 * own key prefix (saga:it-<run>:) and deletes those keys afterwards; nothing else in the Redis
 * database is touched.
 */
import type { FastifyInstance } from "fastify";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { RedisCache } from "../src/cache.js";
import { loadSettings } from "../src/config.js";
import { writeOutbox } from "../src/messaging/outbox.js";
import { buildServer } from "../src/server.js";
import type { OrderSystem } from "../src/system.js";
import { makeSystem, orderInput, place, view } from "./helpers.js";

const REDIS_URL = process.env.REDIS_URL;
const PREFIX = `saga:it-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 6)}:`;

describe.skipIf(!REDIS_URL)("Redis in front of the database", { timeout: 30_000 }, () => {
  let cache: RedisCache;
  const systems: OrderSystem[] = [];
  const apps: FastifyInstance[] = [];

  beforeAll(async () => {
    cache = await RedisCache.connect({ ...loadSettings({ REDIS_URL, REDIS_KEY_PREFIX: PREFIX, REDIS_CA_CERT: process.env.REDIS_CA_CERT }).redis, url: REDIS_URL! });
    expect(await cache.health()).toBe("ok");
  });

  afterEach(async () => {
    while (apps.length) await apps.pop()!.close();
    while (systems.length) await systems.pop()!.stop();
  });

  afterAll(async () => {
    if (!cache) return;
    await cache.clearPrefix();
    await cache.close();
  });

  async function setup(options: Parameters<typeof makeSystem>[0] = {}) {
    const made = await makeSystem({ cache, ...options });
    systems.push(made.system);
    const app = buildServer(made.system);
    apps.push(app);
    return { ...made, app };
  }

  const post = (app: FastifyInstance, key: string, payload: unknown) =>
    app.inject({ method: "POST", url: "/orders", headers: { "idempotency-key": key }, payload: payload as object });

  it("reserves the Idempotency-Key with SET NX EX, stores the outcome for replays, and rejects a different body", async () => {
    const { app } = await setup();
    const key = `idem-${PREFIX}`;
    const first = await post(app, key, orderInput());
    expect(first.statusCode).toBe(201);
    const stored = JSON.parse((await cache.redis.get(`${PREFIX}idem:${key}`))!);
    expect(stored).toMatchObject({ state: "done", orderId: first.json().orderId });
    const ttl = await cache.redis.ttl(`${PREFIX}idem:${key}`);
    expect(ttl).toBeGreaterThan(86_000);
    expect(ttl).toBeLessThanOrEqual(86_400);

    const again = await post(app, key, orderInput());
    expect(again.statusCode).toBe(200);
    expect(again.headers["idempotent-replayed"]).toBe("true");
    expect(again.json().orderId).toBe(first.json().orderId);

    const different = await post(app, key, orderInput({ lines: [{ sku: "LAMP-150", quantity: 2 }] }));
    expect(different.statusCode).toBe(409);
    expect(different.json().error).toMatch(/different request body/);
  });

  it("answers 409 while another request holds the key, and concurrent requests create one order", async () => {
    const { app, system } = await setup();
    await cache.redis.set(`${PREFIX}idem:held`, JSON.stringify({ state: "pending", requestHash: "x" }), "EX", 30);
    const held = await post(app, "held", orderInput());
    expect(held.statusCode).toBe(409);
    expect(held.json().error).toMatch(/still being processed/);
    expect(await system.store.orders.count()).toBe(0);

    const results = await Promise.all(Array.from({ length: 6 }, () => post(app, "burst", orderInput())));
    const codes = results.map((r) => r.statusCode);
    expect(codes.filter((c) => c === 201)).toHaveLength(1);
    expect(codes.every((c) => c === 201 || c === 200 || c === 409)).toBe(true);
    expect(await system.store.orders.count()).toBe(1);
  });

  it("serves GET /orders/:id from Redis until the saga changes the order, then reads the new version", async () => {
    const { app, system } = await setup();
    const orderId = (await post(app, "view-1", orderInput())).json().orderId as string;
    const get = async () => (await app.inject({ method: "GET", url: `/orders/${orderId}` })).json();
    const before = { ...cache.stats.orderView };
    const a = await get();
    const b = await get();
    expect(b).toEqual(a);
    expect(cache.stats.orderView.misses - before.misses).toBe(1);
    expect(cache.stats.orderView.hits - before.hits).toBe(1);
    const version = Number((await cache.redis.get(`${PREFIX}order:${orderId}:v`)) ?? "0");
    const viewTtl = await cache.redis.ttl(`${PREFIX}order:${orderId}:view:${version}`);
    expect(viewTtl).toBeGreaterThan(0);
    expect(viewTtl).toBeLessThanOrEqual(30);

    await system.drain();
    const after = await get();
    expect(Number(await cache.redis.get(`${PREFIX}order:${orderId}:v`))).toBeGreaterThan(version);
    expect(after.saga.state).toBe("COMPLETED");
    expect(after.saga.state).not.toBe(a.saga.state);
  });

  it("caches the agent's decision by issue id, serves a redelivered issue from Redis, and refills Redis from the database on a miss", async () => {
    const { system, exporter } = await setup();
    const orderId = await place(system, { paymentToken: "tok_processor_down" }, "decline-1");
    await system.drain();
    expect((await view(system, orderId)).saga.state).toBe("CANCELLED");
    const [command] = (await system.store.outbox.byType("ResolveIssue")).filter((r) => (r.payload as { orderId: string }).orderId === orderId);
    const issueId = (command!.payload as { issueId: string }).issueId;
    const cached = JSON.parse((await cache.redis.get(`${PREFIX}decision:${issueId}`))!);
    expect(cached).toEqual(await system.store.agent.decision(issueId));

    // Send the same issue again under a new message id, as a retried upstream would.
    const resend = async () => {
      await system.store.transaction((tx) =>
        writeOutbox(tx, system.clock, { topic: command!.topic, type: "ResolveIssue", payload: command!.payload, headers: { orderId } }),
      );
      await system.drain();
      const spans = exporter.getFinishedSpans().filter((s) => s.attributes["agent.cache.source"] !== undefined);
      return spans.at(-1)!.attributes["agent.cache.source"];
    };
    const callsBefore = system.agent.calls;
    expect(await resend()).toBe("redis");

    await cache.redis.del(`${PREFIX}decision:${issueId}`);
    expect(await resend()).toBe("database");
    expect(JSON.parse((await cache.redis.get(`${PREFIX}decision:${issueId}`))!)).toEqual(cached);
    expect(system.agent.calls).toBe(callsBefore); // no second model call either way
    const ttl = await cache.redis.ttl(`${PREFIX}decision:${issueId}`);
    expect(ttl).toBeGreaterThan(86_000);
  });

  it("falls back to the database when Redis is unreachable, and /health reports redis: down", async () => {
    const down = await RedisCache.connect(
      { ...loadSettings({}).redis, url: "redis://127.0.0.1:1/7", keyPrefix: PREFIX, commandTimeoutMs: 200 },
      () => {},
    );
    try {
      const { app, system } = await setup({ cache: down });
      const created = await post(app, "down-1", orderInput());
      expect(created.statusCode).toBe(201);
      expect((await post(app, "down-1", orderInput())).statusCode).toBe(200); // replayed from the database's unique key
      await system.drain();
      const order = (await app.inject({ method: "GET", url: `/orders/${created.json().orderId}` })).json();
      expect(order.saga.state).toBe("COMPLETED");
      const health = (await app.inject({ method: "GET", url: "/health" })).json();
      expect(health).toMatchObject({ status: "ok", redis: "down", database: "sqlite" });
      expect(down.stats.idempotency.errors + down.stats.orderView.errors).toBeGreaterThan(0);
    } finally {
      await down.close();
    }
  });
});
