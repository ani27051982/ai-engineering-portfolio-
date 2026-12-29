// Tests for the hash-chained audit log and the in-memory platform's locks and
// rate limits.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from "vitest";
import { MemorySupportStore } from "../../src/store/memory.js";
import { auditHash, GENESIS_HASH, verifyChain } from "../../src/store/audit.js";
import { MemoryPlatform } from "../../src/platform/memory.js";

const at = "2026-12-01T12:00:00.000Z";

describe("audit log", () => {
  it("chains hashes and masks personal data", async () => {
    const store = new MemorySupportStore();
    const a = await store.appendAudit(
      { actor: "agent:orders", event: "identity.verified", data: { email: "maya.chen@example.com" } },
      at,
    );
    const b = await store.appendAudit(
      { actor: "agent:orders", event: "x", data: { note: "call +1 415 555 0134" } },
      at,
    );
    expect(a.prevHash).toBe(GENESIS_HASH);
    expect(b.prevHash).toBe(a.hash);
    expect(a.hash).toBe(auditHash(a));
    expect(a.data.email).toBe("[masked]");
    expect(JSON.stringify(b.data)).not.toContain("555 0134");
    expect(await store.verifyAudit()).toEqual({ ok: true, entries: 2 });
  });

  it("detects an edited entry and a removed one", async () => {
    const store = new MemorySupportStore();
    for (let i = 0; i < 4; i++) await store.appendAudit({ actor: "t", event: `e${i}`, data: { i } }, at);
    const entries = await store.listAudit({});
    expect(verifyChain(entries.filter((e) => e.seq !== 2))).toMatchObject({ ok: false, brokenAt: 3 });
    store.tamperAudit(3, { i: 99 });
    expect(await store.verifyAudit()).toMatchObject({ ok: false, brokenAt: 3 });
  });

  it("detects that the newest entries were removed", async () => {
    const store = new MemorySupportStore();
    for (let i = 0; i < 4; i++) await store.appendAudit({ actor: "t", event: `e${i}`, data: { i } }, at);
    expect(await store.verifyAudit()).toEqual({ ok: true, entries: 4 });
    store.dropLastAudit();
    expect(await store.verifyAudit()).toEqual({ ok: false, entries: 3, brokenAt: 4 });
  });
});

describe("memory platform", () => {
  it("locks, counts and expires", async () => {
    let now = 0;
    const p = new MemoryPlatform(() => now);
    const token = await p.acquireLock("conv:1", 1_000);
    expect(token).toBeTruthy();
    expect(await p.acquireLock("conv:1", 1_000)).toBeNull();
    await p.releaseLock("conv:1", "wrong-token");
    expect(await p.acquireLock("conv:1", 1_000)).toBeNull();
    await p.releaseLock("conv:1", token!);
    expect(await p.acquireLock("conv:1", 1_000)).toBeTruthy();
    expect((await p.rateLimit("k", 2, 60)).allowed).toBe(true);
    expect((await p.rateLimit("k", 2, 60)).allowed).toBe(true);
    expect((await p.rateLimit("k", 2, 60)).allowed).toBe(false);
    now += 61_000;
    expect((await p.rateLimit("k", 2, 60)).allowed).toBe(true);
    expect(await p.claimOnce("x", 10)).toBe(true);
    expect(await p.claimOnce("x", 10)).toBe(false);
  });
});
