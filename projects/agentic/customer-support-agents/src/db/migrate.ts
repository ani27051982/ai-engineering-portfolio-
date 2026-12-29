// Author: Animesh Kumar Dubey

/**
 * Schema migrations with node-pg-migrate: plain SQL files in migrations/, applied in file name order
 * and recorded in pgmigrations. node-pg-migrate holds a Postgres advisory lock while it runs, so
 * replicas that start together apply each file once.
 */
import { existsSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { runner } from "node-pg-migrate";
import { postgresConfig } from "../config.js";

/** migrations/ at the project root, from src/db (tsx) or dist/src/db (compiled). */
export function migrationsDir(): string {
  const here = dirname(fileURLToPath(import.meta.url));
  for (const candidate of [join(here, "..", "..", "migrations"), join(here, "..", "..", "..", "migrations")]) {
    if (existsSync(candidate)) return resolve(candidate);
  }
  throw new Error(`migrations directory not found near ${here}`);
}

export async function migrate(
  url: string,
  opts: { caCert?: string; direction?: "up" | "down"; count?: number; log?: (msg: string) => void } = {},
): Promise<string[]> {
  const cfg = postgresConfig(url, opts.caCert);
  const applied = await runner({
    databaseUrl: { connectionString: cfg.connectionString, ...(cfg.ssl !== undefined ? { ssl: cfg.ssl } : {}) },
    dir: migrationsDir(),
    direction: opts.direction ?? "up",
    ...(opts.count !== undefined ? { count: opts.count } : {}),
    migrationsTable: "pgmigrations",
    checkOrder: true,
    singleTransaction: false, // one transaction, and so one table lock, per file
    log: opts.log ?? (() => undefined),
    verbose: false,
  });
  return applied.map((m) => m.name);
}
