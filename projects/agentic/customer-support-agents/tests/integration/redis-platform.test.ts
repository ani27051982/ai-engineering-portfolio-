// Integration tests for the Redis platform: locks, rate limits, idempotency,
// sessions and events.
//
// Author: Animesh Kumar Dubey

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { RedisPlatform } from "../../src/platform/redis.js";
import type { AgentEvent } from "../../src/agents/events.js";
import { REDIS_URL, RUN, cleanRedis } from "./env.js";

const prefix = `support:it:${RUN}:redis:`;
let a: RedisPlatform;
let b: RedisPlatform;

beforeAll(async () => {
  a = await RedisPlatform.connect(REDIS_URL, prefix);
  b = await RedisPlatform.connect(REDIS_URL, prefix);
});
afterAll(async () => {
  await a.close();
  await b.close();
  await cleanRedis(prefix);
});

describe("Redis platform (DB 15, own prefix)", () => {
  it("grants a lock to one holder and releases it only with the holder's token", async () => {
    const [t1, t2] = await Promise.all([a.acquireLock("conv:x", 5_000), b.acquireLock("conv:x", 5_000)]);
    expect([t1, t2].filter(Boolean)).toHaveLength(1);
    const token = (t1 ?? t2)!;
    await a.releaseLock("conv:x", "not-the-token");
    expect(await b.acquireLock("conv:x", 5_000)).toBeNull();
    await a.releaseLock("conv:x", token);
    expect(await b.acquireLock("conv:x", 5_000)).toBeTruthy();
  });

  it("extends a lock only for its holder", async () => {
    const token = (await a.acquireLock("conv:y", 1_000))!;
    expect(await b.extendLock("conv:y", "not-the-token", 60_000)).toBe(false);
    expect(await b.extendLock("conv:y", token, 60_000)).toBe(true);
    await new Promise((r) => setTimeout(r, 1_100));
    expect(await b.acquireLock("conv:y", 1_000)).toBeNull();
    await a.releaseLock("conv:y", token);
    expect(await a.extendLock("conv:y", token, 60_000)).toBe(false);
  });

  it("gives a count back within the window", async () => {
    await a.rateLimit("verify:x", 1, 86_400);
    await b.releaseRate("verify:x", 86_400);
    expect((await a.rateLimit("verify:x", 1, 86_400)).allowed).toBe(true);
    expect((await a.rateLimit("verify:x", 1, 86_400)).allowed).toBe(false);
    await a.releaseRate("verify:never-used", 86_400);
    expect((await a.rateLimit("verify:never-used", 1, 86_400)).allowed).toBe(true);
  });

  it("limits a fixed window across connections", async () => {
    const results = await Promise.all(Array.from({ length: 6 }, (_, i) => (i % 2 ? a : b).rateLimit("msg:c1", 4, 60)));
    expect(results.filter((r) => r.allowed)).toHaveLength(4);
    expect(results.find((r) => !r.allowed)?.resetSeconds).toBeGreaterThan(0);
  });

  it("claims an idempotency key once", async () => {
    const claims = await Promise.all([a.claimOnce("k1", 60), b.claimOnce("k1", 60), a.claimOnce("k1", 60)]);
    expect(claims.filter(Boolean)).toHaveLength(1);
  });

  it("keeps sessions and typing state with a TTL", async () => {
    await a.saveSession(
      "conv_1",
      { status: "open", verified: true, turn: 2, recent: [{ role: "customer", text: "hi" }] },
      60,
    );
    expect(await b.loadSession("conv_1")).toMatchObject({ verified: true, turn: 2 });
    await a.setTyping("conv_1", "billing");
    expect(await b.getTyping("conv_1")).toBe("billing");
    await a.setTyping("conv_1", null);
    expect(await b.getTyping("conv_1")).toBeNull();
    expect(await b.loadSession("conv_missing")).toBeUndefined();
  });

  it("is really subscribed when subscribe returns, also for the second subscriber of a conversation", async () => {
    const c = await RedisPlatform.connect(REDIS_URL, prefix);
    try {
      const got: string[] = [];
      const first = c.subscribe("conv_3", () => got.push("first"));
      await c.subscribe("conv_3", () => got.push("second"));
      await a.publish("conv_3", { type: "token", text: "Hello" });
      await expect.poll(() => got.length, { timeout: 2_000 }).toBe(2);
      await first;
    } finally {
      await c.close();
    }
  });

  it("relays agent events to subscribers on another connection", async () => {
    const got: AgentEvent[] = [];
    const unsubscribe = await b.subscribe("conv_2", (e) => got.push(e));
    await a.publish("conv_2", { type: "agent", agent: "orders", label: "Orders and shipping agent" });
    await a.publish("conv_2", { type: "token", text: "Hello" });
    await a.publish("conv_other", { type: "token", text: "not for us" });
    await expect.poll(() => got.length, { timeout: 3_000 }).toBe(2);
    expect(got[1]).toEqual({ type: "token", text: "Hello" });
    await unsubscribe();
    await a.ping();
  });
});
