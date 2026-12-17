// Creates the pg connection pool from DATABASE_URL and provides date and
// pgvector literal helpers.
//
// Author: Animesh Kumar Dubey

import pg from "pg";
import { postgresConfig } from "../config.js";

/** A pg pool from DATABASE_URL, with sslmode handled as libpq does (see postgresConfig). */
export function createPool(url: string, opts: { max?: number; caCert?: string } = {}): pg.Pool {
  const cfg = postgresConfig(url, opts.caCert);
  return new pg.Pool({
    connectionString: cfg.connectionString,
    ...(cfg.ssl !== undefined ? { ssl: cfg.ssl } : {}),
    max: opts.max ?? 10,
    idleTimeoutMillis: 30_000,
    connectionTimeoutMillis: 10_000,
    application_name: "customer-support-agents",
  });
}

export const iso = (v: unknown): string => (v instanceof Date ? v.toISOString() : String(v));
export const isoOpt = (v: unknown): string | undefined => (v === null || v === undefined ? undefined : iso(v));
export const vectorLiteral = (v: number[]): string => `[${v.map((x) => (Number.isFinite(x) ? x : 0)).join(",")}]`;
