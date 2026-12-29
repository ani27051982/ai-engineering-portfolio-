// Author: Animesh Kumar Dubey

/**
 * Redis implementation. Every key is under REDIS_KEY_PREFIX (default "support:"):
 *   events:<conversation>        pub/sub channel of live agent events
 *   lock:<name>                  SET NX PX, extended and released only by its holder (Lua)
 *   rl:<key>:<window>            fixed-window counters (INCR + EXPIRE)
 *   once:<key>                   claims that expire (SET NX EX); no payment depends on one
 *   session:<conversation>       latest snapshot: status and the last transcript lines (JSON, EX)
 *   typing:<conversation>        which agent is working (EX 15)
 */
import { randomBytes } from "node:crypto";
import type { Redis as RedisClient } from "ioredis";
import type { AgentEvent } from "../agents/events.js";
import type { Platform, RateLimitResult, SessionSnapshot } from "./types.js";
import { redisTls } from "../config.js";

const EXTEND = `if redis.call("get", KEYS[1]) == ARGV[1] then return redis.call("pexpire", KEYS[1], ARGV[2]) else return 0 end`;
const GIVE_BACK = `if tonumber(redis.call("get", KEYS[1]) or "0") > 0 then return redis.call("decr", KEYS[1]) else return 0 end`;
const RELEASE = `if redis.call("get", KEYS[1]) == ARGV[1] then return redis.call("del", KEYS[1]) else return 0 end`;

export class RedisPlatform implements Platform {
  readonly kind = "redis" as const;
  private subscriber?: RedisClient;
  private readonly handlers = new Map<string, { set: Set<(e: AgentEvent) => void>; ready: Promise<unknown> }>();

  private constructor(
    private readonly redis: RedisClient,
    private readonly prefix: string,
    private readonly makeSubscriber: () => RedisClient,
  ) {}

  static async connect(url: string, prefix: string, caCert?: string): Promise<RedisPlatform> {
    const { Redis } = await import("ioredis");
    const tls = redisTls(url, caCert);
    const make = () =>
      new Redis(url, {
        maxRetriesPerRequest: 2,
        enableOfflineQueue: true,
        connectTimeout: 5_000,
        commandTimeout: 5_000, // a server that never answers
        keepAlive: 10_000,
        lazyConnect: false,
        ...(tls ? { tls } : {}),
      });
    const client = make();
    await client.ping();
    return new RedisPlatform(client, prefix, make);
  }

  private k(key: string): string {
    return `${this.prefix}${key}`;
  }

  async publish(conversationId: string, event: AgentEvent): Promise<void> {
    await this.redis.publish(this.k(`events:${conversationId}`), JSON.stringify(event));
  }

  async subscribe(conversationId: string, handler: (event: AgentEvent) => void): Promise<() => Promise<void>> {
    if (!this.subscriber) {
      this.subscriber = this.makeSubscriber();
      this.subscriber.on("message", (channel: string, raw: string) => {
        const set = this.handlers.get(channel)?.set;
        if (!set) return;
        let event: AgentEvent;
        try {
          event = JSON.parse(raw) as AgentEvent;
        } catch {
          return;
        }
        for (const h of set) h(event);
      });
    }
    const channel = this.k(`events:${conversationId}`);
    let entry = this.handlers.get(channel);
    if (!entry) {
      entry = { set: new Set(), ready: this.subscriber.subscribe(channel) };
      this.handlers.set(channel, entry);
    }
    const { set, ready } = entry;
    set.add(handler);
    const unsubscribe = async () => {
      if (!set.delete(handler) || set.size > 0 || this.handlers.get(channel)?.set !== set) return;
      this.handlers.delete(channel);
      await this.subscriber?.unsubscribe(channel);
    };
    try {
      await ready;
    } catch (err) {
      await unsubscribe().catch(() => undefined);
      throw err;
    }
    return unsubscribe;
  }

  async acquireLock(name: string, ttlMs: number): Promise<string | null> {
    const token = randomBytes(8).toString("hex");
    const ok = await this.redis.set(this.k(`lock:${name}`), token, "PX", ttlMs, "NX");
    return ok === "OK" ? token : null;
  }

  async extendLock(name: string, token: string, ttlMs: number): Promise<boolean> {
    return (await this.redis.eval(EXTEND, 1, this.k(`lock:${name}`), token, ttlMs)) === 1;
  }

  async releaseLock(name: string, token: string): Promise<void> {
    await this.redis.eval(RELEASE, 1, this.k(`lock:${name}`), token);
  }

  async rateLimit(key: string, limit: number, windowSeconds: number): Promise<RateLimitResult> {
    const nowS = Math.floor(Date.now() / 1000);
    const window = Math.floor(nowS / windowSeconds);
    const k = this.k(`rl:${key}:${window}`);
    const [[, n]] = (await this.redis
      .multi()
      .incr(k)
      .expire(k, windowSeconds + 1)
      .exec()) as [[null, number], [null, number]];
    return {
      allowed: n <= limit,
      remaining: Math.max(limit - n, 0),
      resetSeconds: (window + 1) * windowSeconds - nowS,
    };
  }

  async releaseRate(key: string, windowSeconds: number): Promise<void> {
    const window = Math.floor(Math.floor(Date.now() / 1000) / windowSeconds);
    await this.redis.eval(GIVE_BACK, 1, this.k(`rl:${key}:${window}`));
  }

  async claimOnce(key: string, ttlSeconds: number): Promise<boolean> {
    return (await this.redis.set(this.k(`once:${key}`), "1", "EX", ttlSeconds, "NX")) === "OK";
  }

  async saveSession(conversationId: string, snapshot: SessionSnapshot, ttlSeconds: number): Promise<void> {
    await this.redis.set(this.k(`session:${conversationId}`), JSON.stringify(snapshot), "EX", ttlSeconds);
  }

  async loadSession(conversationId: string): Promise<SessionSnapshot | undefined> {
    const raw = await this.redis.get(this.k(`session:${conversationId}`));
    return raw ? (JSON.parse(raw) as SessionSnapshot) : undefined;
  }

  async setTyping(conversationId: string, agent: string | null): Promise<void> {
    if (agent) await this.redis.set(this.k(`typing:${conversationId}`), agent, "EX", 15);
    else await this.redis.del(this.k(`typing:${conversationId}`));
  }

  async getTyping(conversationId: string): Promise<string | null> {
    return this.redis.get(this.k(`typing:${conversationId}`));
  }

  async ping(): Promise<void> {
    await this.redis.ping();
  }

  async close(): Promise<void> {
    this.subscriber?.disconnect();
    await this.redis.quit().catch(() => undefined);
  }
}
