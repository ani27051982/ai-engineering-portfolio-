// Author: Animesh Kumar Dubey

/**
 * Schema migrations with node-pg-migrate. The migrations are plain SQL files in migrations/, applied
 * in file name order and recorded in the pgmigrations table of the same schema. node-pg-migrate takes
 * a Postgres advisory lock while it runs, and here it waits for it (its default is to fail), so several
 * replicas starting at once apply each file once and all of them start.
 */
import { existsSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { runner } from 'node-pg-migrate';
import { postgresConfig, type DatabaseSettings } from './config.js';

/** migrations/ at the project root, from src/db (tsx) or dist/src/db (compiled). */
export function migrationsDir(): string {
  const here = dirname(fileURLToPath(import.meta.url));
  for (const candidate of [join(here, '..', '..', 'migrations'), join(here, '..', '..', '..', 'migrations')]) {
    if (existsSync(candidate)) return resolve(candidate);
  }
  throw new Error(`migrations directory not found near ${here}`);
}

/** Longest wait for another process's migrations, or for a table the previous version is using. */
const LOCK_TIMEOUT_MS = 60_000;

export async function migrate(settings: DatabaseSettings, opts: { direction?: 'up' | 'down'; count?: number; log?: (msg: string) => void } = {}): Promise<string[]> {
  const { connectionString, ssl } = postgresConfig(settings.url, settings.caCert);
  const applied = await runner({
    // A client config rather than the URL, so the migrations use the same TLS settings as the pool.
    databaseUrl: { connectionString, ...(ssl !== undefined ? { ssl } : {}), options: `-c lock_timeout=${LOCK_TIMEOUT_MS}`, connectionTimeoutMillis: 5_000, keepAlive: true },
    advisoryLockMode: 'wait',
    dir: migrationsDir(),
    direction: opts.direction ?? 'up',
    ...(opts.count !== undefined ? { count: opts.count } : {}),
    migrationsTable: 'pgmigrations',
    schema: settings.schema,
    createSchema: true,
    checkOrder: true,
    singleTransaction: true,
    log: opts.log ?? (() => undefined),
    verbose: false,
  });
  return applied.map((m) => m.name);
}
