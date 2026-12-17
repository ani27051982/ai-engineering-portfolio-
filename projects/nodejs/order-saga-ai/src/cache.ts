// Author: Animesh Kumar Dubey

/**
 * Redis, for three things it is good at. Postgres (or SQLite) stays the system of record for all
 * of them, so every method degrades to "not available" when Redis is unreachable and the caller
 * falls back to the database.
 *
 *   saga:idem:<key>               Idempotency-Key reservation for POST /orders (SET NX EX), then the
 *                                 stored outcome {hash, orderId, traceId} for replays across replicas
 *   saga:order:<id>:v             version of an order, INCR on every change (after commit)
 *   saga:order:<id>:view:<v>      cached GET /orders/:id body for that version, short TTL
 *   saga:decision:<issueId>       the agent's guarded decision, a fast path in front of agent.decisions
 */
import type { Redis as RedisClient } from "ioredis";
import { redisTls } from "./config.js";

export interface CacheSettings {
  /** redis:// or rediss:// (TLS: ElastiCache in-transit encryption, Azure Cache on 6380, Memorystore). */
  url: string;
  /** REDIS_CA_CERT: verifies a server certificate outside the system trust store (Memorystore's CA). */
  caCert?: string;
  keyPrefix: string;
  /** How long a completed idempotency record is kept (seconds). */
  idempotencyTtlSeconds: number;
  /** How long a reservation may stay pending before another request may take over the key (seconds). */
  idempotencyLockSeconds: number;
  orderViewTtlSeconds: number;
  decisionTtlSeconds: number;
  commandTimeoutMs: number;
}

export type Reservation =
  | { kind: "reserved" }
  | { kind: "in_progress"; requestHash: string }
  | { kind: "done"; requestHash: string; orderId: string; traceId: string | null }
  /** Redis is off or unreachable: the database's unique key decides. */
  | { kind: "unavailable" };

export interface CacheStats {
  hits: number;
  misses: number;
  errors: number;
}

export interface Cache {
  readonly enabled: boolean;
  readonly stats: { orderView: CacheStats; decision: CacheStats; idempotency: CacheStats };
  reserveIdempotencyKey(key: string, requestHash: string): Promise<Reservation>;
  completeIdempotencyKey(key: string, record: { requestHash: string; orderId: string; traceId: string | null }): Promise<void>;
  releaseIdempotencyKey(key: string): Promise<void>;
  /** Returns the cached view of the order's current version, or loads it and caches it under that version. */
  orderView<T>(orderId: string, load: () => Promise<T | null>): Promise<T | null>;
  invalidateOrder(orderId: string): Promise<void>;
  decision<T>(issueId: string): Promise<T | null>;
  putDecision(issueId: string, decision: unknown): Promise<void>;
  /** "off" (no REDIS_URL), "ok" or "down". */
  health(): Promise<"off" | "ok" | "down">;
  close(): Promise<void>;
}

const emptyStats = (): CacheStats => ({ hits: 0, misses: 0, errors: 0 });

/** No Redis configured: every lookup misses and the database answers. */
export class NoCache implements Cache {
  readonly enabled = false;
  readonly stats = { orderView: emptyStats(), decision: emptyStats(), idempotency: emptyStats() };
  async reserveIdempotencyKey(): Promise<Reservation> {
    return { kind: "unavailable" };
  }
  async completeIdempotencyKey(): Promise<void> {}
  async releaseIdempotencyKey(): Promise<void> {}
  async orderView<T>(_orderId: string, load: () => Promise<T | null>): Promise<T | null> {
    return load();
  }
  async invalidateOrder(): Promise<void> {}
  async decision<T>(): Promise<T | null> {
    return null;
  }
  async putDecision(): Promise<void> {}
  async health(): Promise<"off"> {
    return "off";
  }
  async close(): Promise<void> {}
}

interface IdempotencyValue {
  state: "pending" | "done";
  requestHash: string;
  orderId?: string;
  traceId?: string | null;
}

export class RedisCache implements Cache {
  readonly enabled = true;
  readonly stats = { orderView: emptyStats(), decision: emptyStats(), idempotency: emptyStats() };
  private lastError = 0;

  constructor(
    readonly redis: RedisClient,
    readonly settings: CacheSettings,
    private readonly log: (message: string) => void = (m) => console.error(`[redis] ${m}`),
  ) {}

  /**
   * Connects with settings that fail fast: no offline queue, one retry per command and a short
   * command timeout, so a Redis outage costs a request a few milliseconds, not a hang.
   */
  static async connect(settings: CacheSettings, log?: (message: string) => void): Promise<RedisCache> {
    const { Redis } = await import("ioredis");
    const tls = redisTls(settings.url, settings.caCert);
    const redis = new Redis(settings.url, {
      ...(tls ? { tls } : {}),
      lazyConnect: true,
      enableOfflineQueue: false,
      maxRetriesPerRequest: 1,
      commandTimeout: settings.commandTimeoutMs,
      connectTimeout: 2000,
      retryStrategy: (times) => Math.min(times * 200, 2000),
    });
    redis.on("error", () => undefined); // reported per command below; avoids unhandled error events
    const cache = new RedisCache(redis, settings, log);
    await redis.connect().catch((err) => cache.report("connect", err));
    return cache;
  }

  key(...parts: string[]): string {
    return `${this.settings.keyPrefix}${parts.join(":")}`;
  }

  private report(what: string, err: unknown): void {
    // At most one log line per 10 seconds while Redis is down.
    const now = Date.now();
    if (now - this.lastError > 10_000) this.log(`${what}: ${(err as Error).message}; falling back to the database`);
    this.lastError = now;
  }

  async reserveIdempotencyKey(key: string, requestHash: string): Promise<Reservation> {
    const k = this.key("idem", key);
    try {
      const pending: IdempotencyValue = { state: "pending", requestHash };
      const set = await this.redis.set(k, JSON.stringify(pending), "EX", this.settings.idempotencyLockSeconds, "NX");
      if (set === "OK") {
        this.stats.idempotency.misses++;
        return { kind: "reserved" };
      }
      const raw = await this.redis.get(k);
      if (raw === null) return { kind: "unavailable" }; // expired in between: let the database decide
      this.stats.idempotency.hits++;
      const value = JSON.parse(raw) as IdempotencyValue;
      if (value.state === "done" && value.orderId) {
        return { kind: "done", requestHash: value.requestHash, orderId: value.orderId, traceId: value.traceId ?? null };
      }
      return { kind: "in_progress", requestHash: value.requestHash };
    } catch (err) {
      this.stats.idempotency.errors++;
      this.report("idempotency reservation", err);
      return { kind: "unavailable" };
    }
  }

  async completeIdempotencyKey(key: string, record: { requestHash: string; orderId: string; traceId: string | null }): Promise<void> {
    const value: IdempotencyValue = { state: "done", ...record };
    try {
      await this.redis.set(this.key("idem", key), JSON.stringify(value), "EX", this.settings.idempotencyTtlSeconds);
    } catch (err) {
      this.stats.idempotency.errors++;
      this.report("idempotency record", err);
    }
  }

  async releaseIdempotencyKey(key: string): Promise<void> {
    try {
      await this.redis.del(this.key("idem", key));
    } catch (err) {
      this.report("idempotency release", err);
    }
  }

  /**
   * Versioned cache entries instead of delete-on-write: a reader that loaded an old row just
   * before a write committed stores it under the old version, which no reader asks for again
   * once the writer has bumped the version. So a slow reader cannot put a stale view back.
   */
  async orderView<T>(orderId: string, load: () => Promise<T | null>): Promise<T | null> {
    let version: string;
    try {
      version = (await this.redis.get(this.key("order", orderId, "v"))) ?? "0";
      const cached = await this.redis.get(this.key("order", orderId, "view", version));
      if (cached !== null) {
        this.stats.orderView.hits++;
        return JSON.parse(cached) as T;
      }
    } catch (err) {
      this.stats.orderView.errors++;
      this.report("order view read", err);
      return load();
    }
    this.stats.orderView.misses++;
    const view = await load();
    if (view !== null) {
      await this.redis
        .set(this.key("order", orderId, "view", version), JSON.stringify(view), "EX", this.settings.orderViewTtlSeconds)
        .catch((err) => this.report("order view write", err));
    }
    return view;
  }

  async invalidateOrder(orderId: string): Promise<void> {
    const versionKey = this.key("order", orderId, "v");
    try {
      // The version key outlives the views it versions by far, so a version number is never reused.
      await this.redis.multi().incr(versionKey).expire(versionKey, Math.max(86_400, this.settings.orderViewTtlSeconds * 10)).exec();
    } catch (err) {
      this.stats.orderView.errors++;
      this.report("order view invalidation", err);
    }
  }

  async decision<T>(issueId: string): Promise<T | null> {
    try {
      const raw = await this.redis.get(this.key("decision", issueId));
      if (raw === null) {
        this.stats.decision.misses++;
        return null;
      }
      this.stats.decision.hits++;
      return JSON.parse(raw) as T;
    } catch (err) {
      this.stats.decision.errors++;
      this.report("decision read", err);
      return null;
    }
  }

  async putDecision(issueId: string, decision: unknown): Promise<void> {
    try {
      await this.redis.set(this.key("decision", issueId), JSON.stringify(decision), "EX", this.settings.decisionTtlSeconds);
    } catch (err) {
      this.stats.decision.errors++;
      this.report("decision write", err);
    }
  }

  async health(): Promise<"ok" | "down"> {
    try {
      return (await this.redis.ping()) === "PONG" ? "ok" : "down";
    } catch {
      return "down";
    }
  }

  /**
   * Deletes every key under this cache's prefix (SCAN + DEL, never FLUSHDB), so other prefixes in
   * the same Redis database are left alone. Used by the tests and by `npm run demo -- --reset`.
   */
  async clearPrefix(): Promise<number> {
    let cursor = "0";
    let deleted = 0;
    do {
      const [next, keys] = await this.redis.scan(cursor, "MATCH", `${this.settings.keyPrefix}*`, "COUNT", 500);
      if (keys.length > 0) deleted += await this.redis.del(...keys);
      cursor = next;
    } while (cursor !== "0");
    return deleted;
  }

  async close(): Promise<void> {
    await this.redis.quit().catch(() => this.redis.disconnect());
  }
}
