// Author: Animesh Kumar Dubey

/**
 * Integration wiring. Reads DATABASE_URL, REDIS_URL and KAFKA_BOOTSTRAP_SERVERS (local defaults: the
 * supportagents database, Redis DB 15 and a broker on 9092). Every run uses its own id namespace,
 * Redis key prefix, Kafka topic prefix and consumer groups, so runs never collide.
 */
import { randomBytes } from "node:crypto";
import type pg from "pg";
import { loadSettings, type Settings } from "../../src/config.js";
import { createPool } from "../../src/db/pool.js";
import { migrate } from "../../src/db/migrate.js";
import { seedCommerce } from "../../src/commerce/postgres.js";
import { generateDataset } from "../../src/commerce/dataset.js";
import { indexHelpCenter } from "../../src/helpcenter/postgres.js";
import { HashingEmbedder } from "../../src/helpcenter/text.js";
import { BUSINESS_DATE, type OutsideWorld } from "../helpers.js";

export const DATABASE_URL = process.env.DATABASE_URL ?? "postgres://portfolio:portfolio@localhost:5432/supportagents";
export const REDIS_URL = process.env.REDIS_URL ?? "redis://localhost:6379/15";
export const KAFKA = process.env.KAFKA_BOOTSTRAP_SERVERS ?? "localhost:9092";
export const RUN = randomBytes(4).toString("hex");
export const embedder = new HashingEmbedder();

export function integrationSettings(env: Record<string, string> = {}): Settings {
  return loadSettings({
    LOG_LEVEL: "silent",
    BUSINESS_DATE,
    DATABASE_URL,
    DB_MIGRATE: "false",
    REDIS_URL,
    REDIS_KEY_PREFIX: `support:it:${RUN}:`,
    KAFKA_BOOTSTRAP_SERVERS: KAFKA,
    KAFKA_TOPIC_PREFIX: `support.it${RUN}.`,
    KAFKA_GROUP: `support-it-${RUN}`,
    KAFKA_RETRY_BACKOFF_MS: "10",
    KAFKA_RETRY_BACKOFF_MAX_MS: "40",
    ...env,
  });
}

/** Migrates, reloads the synthetic store and re-indexes the help centre. */
export async function prepareDatabase(): Promise<pg.Pool> {
  await migrate(DATABASE_URL);
  const pool = createPool(DATABASE_URL, { max: 8 });
  await pool.query("TRUNCATE outbox"); // events that an earlier test file left for a broker
  await seedCommerce(pool, generateDataset({ businessDate: BUSINESS_DATE }));
  await indexHelpCenter(pool, embedder);
  return pool;
}

/** The warehouse and the price list, on the same tables as the store. */
export function postgresWorld(pool: pg.Pool): OutsideWorld {
  return {
    setReturn: async (id, status) =>
      void (await pool.query("UPDATE commerce.returns SET status = $2 WHERE id = $1", [id, status])),
    setPrice: async (sku, cents) =>
      void (await pool.query("UPDATE commerce.products SET price_cents = $2 WHERE sku = $1", [sku, cents])),
  };
}

/** Deletes this run's Redis keys (only under its own prefix, in DB 15). */
export async function cleanRedis(prefix: string): Promise<void> {
  const { Redis } = await import("ioredis");
  const r = new Redis(REDIS_URL);
  try {
    let cursor = "0";
    do {
      const [next, keys] = await r.scan(cursor, "MATCH", `${prefix}*`, "COUNT", 200);
      cursor = next;
      if (keys.length) await r.del(...keys);
    } while (cursor !== "0");
  } finally {
    r.disconnect();
  }
}
