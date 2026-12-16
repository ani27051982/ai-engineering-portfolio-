/**
 * Helpers for the integration tests against real Postgres, Redis and Kafka. Every run isolates
 * itself: its own Postgres schema (dropped afterwards), its own Redis key prefix (deleted afterwards)
 * and its own Kafka topics and consumer groups (deleted afterwards).
 */
import pg from 'pg';
import type { DatabaseSettings } from '../src/db/config.js';
import { migrate } from '../src/db/migrate.js';
import { createPool, type Pool } from '../src/db/pool.js';
import { createRedis, type Redis } from '../src/redis/client.js';
import type { RedisSettings } from '../src/redis/config.js';

export const DATABASE_URL = process.env.DATABASE_URL;
export const REDIS_URL = process.env.REDIS_URL;
export const KAFKA_BROKERS = process.env.KAFKA_BOOTSTRAP_SERVERS;

export function runId(prefix: string): string {
  return `${prefix}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`;
}

export async function waitFor<T>(label: string, fn: () => T | undefined | false | Promise<T | undefined | false>, timeoutMs = 30_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await fn();
    if (value !== undefined && value !== false) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
    await new Promise((r) => setTimeout(r, 100));
  }
}

/**
 * Runs cleanup steps concurrently, each with its own time limit, and never throws: one slow
 * disconnect (a kafkajs consumer waiting out its fetch, a pool waiting for a client) must not stop
 * the others or run the hook past its timeout.
 */
export async function runCleanups(steps: (() => Promise<unknown>)[], perStepMs = 15_000): Promise<void> {
  await Promise.allSettled(
    steps.map((step) =>
      Promise.race([
        Promise.resolve().then(step),
        new Promise((resolve) => setTimeout(resolve, perStepMs).unref()),
      ]),
    ),
  );
}

export interface TestDatabase {
  settings: DatabaseSettings;
  pool: Pool;
  drop(): Promise<void>;
}

/** A fresh schema with every migration applied. */
export async function createTestDatabase(prefix = 'it'): Promise<TestDatabase> {
  const schema = runId(prefix).toLowerCase();
  const settings: DatabaseSettings = { url: DATABASE_URL!, schema, poolMax: 10, migrateOnStart: false };
  await migrate(settings);
  const pool = createPool(settings);
  return {
    settings,
    pool,
    async drop() {
      await pool.end().catch(() => undefined);
      const admin = new pg.Client({ connectionString: DATABASE_URL });
      await admin.connect();
      try {
        await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
      } finally {
        await admin.end();
      }
    },
  };
}

export interface TestRedis {
  settings: RedisSettings;
  redis: Redis;
  keys(): Promise<string[]>;
  cleanup(): Promise<void>;
}

/** A connection with a key prefix of its own; cleanup deletes only keys under that prefix. */
export async function createTestRedis(overrides: Partial<RedisSettings> = {}): Promise<TestRedis> {
  const settings: RedisSettings = {
    url: REDIS_URL!,
    keyPrefix: `mcp:${runId('it')}:`,
    commandTimeoutMs: 1000,
    clientCacheTtlSeconds: 60,
    ticketDedupeTtlSeconds: 3600,
    rateLimitFailure: 'local',
    clientCache: true,
    ...overrides,
  };
  const redis = createRedis(settings);
  await redis.connect();
  const keys = async (): Promise<string[]> => {
    const found: string[] = [];
    let cursor = '0';
    do {
      const [next, batch] = await redis.scan(cursor, 'MATCH', `${settings.keyPrefix}*`, 'COUNT', 200);
      found.push(...batch);
      cursor = next;
    } while (cursor !== '0');
    return found;
  };
  return {
    settings,
    redis,
    keys,
    async cleanup() {
      const found = await keys().catch(() => []);
      if (found.length > 0) await redis.del(...found).catch(() => undefined);
      redis.disconnect();
    },
  };
}
