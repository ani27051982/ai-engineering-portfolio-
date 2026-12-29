// In-memory platform for event pub/sub, locks, rate limits, idempotency claims
// and sessions.
//
// Author: Animesh Kumar Dubey

import { EventEmitter } from "node:events";
import { randomBytes } from "node:crypto";
import type { AgentEvent } from "../agents/events.js";
import type { Platform, RateLimitResult, SessionSnapshot } from "./types.js";

/** Single-process implementation of the shared state, with the same semantics as the Redis one. */
export class MemoryPlatform implements Platform {
  readonly kind = "memory" as const;
  private readonly bus = new EventEmitter().setMaxListeners(1000);
  private readonly locks = new Map<string, { token: string; until: number }>();
  private readonly counters = new Map<string, { n: number; until: number }>();
  private readonly once = new Map<string, number>();
  private readonly sessions = new Map<string, { s: SessionSnapshot; until: number }>();
  private readonly typing = new Map<string, { agent: string; until: number }>();

  constructor(private readonly now: () => number = Date.now) {}

  async publish(conversationId: string, event: AgentEvent): Promise<void> {
    this.bus.emit(conversationId, structuredClone(event));
  }

  async subscribe(conversationId: string, handler: (event: AgentEvent) => void): Promise<() => Promise<void>> {
    this.bus.on(conversationId, handler);
    return async () => {
      this.bus.off(conversationId, handler);
    };
  }

  async acquireLock(name: string, ttlMs: number): Promise<string | null> {
    const held = this.locks.get(name);
    if (held && held.until > this.now()) return null;
    const token = randomBytes(8).toString("hex");
    this.locks.set(name, { token, until: this.now() + ttlMs });
    return token;
  }

  async extendLock(name: string, token: string, ttlMs: number): Promise<boolean> {
    const held = this.locks.get(name);
    if (held?.token !== token || held.until <= this.now()) return false;
    held.until = this.now() + ttlMs;
    return true;
  }

  async releaseLock(name: string, token: string): Promise<void> {
    if (this.locks.get(name)?.token === token) this.locks.delete(name);
  }

  async rateLimit(key: string, limit: number, windowSeconds: number): Promise<RateLimitResult> {
    const windowMs = windowSeconds * 1000;
    const bucket = `${key}:${Math.floor(this.now() / windowMs)}`;
    const c = this.counters.get(bucket) ?? { n: 0, until: (Math.floor(this.now() / windowMs) + 1) * windowMs };
    c.n += 1;
    this.counters.set(bucket, c);
    return {
      allowed: c.n <= limit,
      remaining: Math.max(limit - c.n, 0),
      resetSeconds: Math.ceil((c.until - this.now()) / 1000),
    };
  }

  async releaseRate(key: string, windowSeconds: number): Promise<void> {
    const c = this.counters.get(`${key}:${Math.floor(this.now() / (windowSeconds * 1000))}`);
    if (c && c.n > 0) c.n -= 1;
  }

  async claimOnce(key: string, ttlSeconds: number): Promise<boolean> {
    const until = this.once.get(key);
    if (until && until > this.now()) return false;
    this.once.set(key, this.now() + ttlSeconds * 1000);
    return true;
  }

  async saveSession(conversationId: string, snapshot: SessionSnapshot, ttlSeconds: number): Promise<void> {
    this.sessions.set(conversationId, { s: structuredClone(snapshot), until: this.now() + ttlSeconds * 1000 });
  }

  async loadSession(conversationId: string): Promise<SessionSnapshot | undefined> {
    const e = this.sessions.get(conversationId);
    return e && e.until > this.now() ? structuredClone(e.s) : undefined;
  }

  async setTyping(conversationId: string, agent: string | null): Promise<void> {
    if (agent) this.typing.set(conversationId, { agent, until: this.now() + 15_000 });
    else this.typing.delete(conversationId);
  }

  async getTyping(conversationId: string): Promise<string | null> {
    const t = this.typing.get(conversationId);
    return t && t.until > this.now() ? t.agent : null;
  }

  async ping(): Promise<void> {}
  async close(): Promise<void> {
    this.bus.removeAllListeners();
  }
}
