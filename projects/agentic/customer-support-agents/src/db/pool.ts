// Creates the pg connection pool from DATABASE_URL and provides date and
// pgvector literal helpers.
//
// Author: Animesh Kumar Dubey

import pg from "pg";
import { postgresConfig } from "../config.js";

/** The server gives up first (statement, lock); the client's own limit is for a server that never answers. */
export const DB_TIMEOUTS = {
  statement_timeout: 20_000,
  lock_timeout: 10_000,
  idle_in_transaction_session_timeout: 60_000,
  query_timeout: 25_000,
};

/** A pg pool from DATABASE_URL, with sslmode handled as libpq does (see postgresConfig) and every call bounded. */
export function createPool(url: string, opts: { max?: number; caCert?: string } = {}): pg.Pool {
  const cfg = postgresConfig(url, opts.caCert);
  const pool = new pg.Pool({
    ...DB_TIMEOUTS,
    keepAlive: true,
    connectionString: cfg.connectionString,
    ...(cfg.ssl !== undefined ? { ssl: cfg.ssl } : {}),
    max: opts.max ?? 10,
    idleTimeoutMillis: 30_000,
    connectionTimeoutMillis: 10_000,
    application_name: "customer-support-agents",
  });
  // An idle connection that breaks is dropped by the pool; without a listener it would end the process.
  pool.on("error", () => undefined);
  return pool;
}

/** Runs `fn` in one transaction. A connection that cannot even roll back is closed, not reused. */
export async function inTransaction<T>(
  pool: pg.Pool,
  fn: (c: pg.PoolClient) => Promise<T>,
  begin = "BEGIN",
): Promise<T> {
  const client = await pool.connect();
  let broken: Error | undefined;
  const lost = (e: Error) => (broken = e); // the server went away between two statements
  client.on("error", lost);
  try {
    await client.query(begin);
    const out = await fn(client);
    await client.query("COMMIT");
    return out;
  } catch (err) {
    await client.query("ROLLBACK").catch((e: Error) => (broken = e));
    throw err;
  } finally {
    client.off("error", lost);
    client.release(broken);
  }
}

export const iso = (v: unknown): string => (v instanceof Date ? v.toISOString() : String(v));
export const isoOpt = (v: unknown): string | undefined => (v === null || v === undefined ? undefined : iso(v));
export const vectorLiteral = (v: number[]): string => `[${v.map((x) => (Number.isFinite(x) ? x : 0)).join(",")}]`;
