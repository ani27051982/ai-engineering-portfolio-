/**
 * Schema migrations with node-pg-migrate. The migrations are plain SQL files in migrations/, applied
 * in file name order and recorded in the pgmigrations table of the same schema. node-pg-migrate takes
 * a Postgres advisory lock while it runs, so several replicas starting at once apply each file once.
 */
import { existsSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { runner } from 'node-pg-migrate';
import type { DatabaseSettings } from './config.js';

/** migrations/ at the project root, from src/db (tsx) or dist/src/db (compiled). */
export function migrationsDir(): string {
  const here = dirname(fileURLToPath(import.meta.url));
  for (const candidate of [join(here, '..', '..', 'migrations'), join(here, '..', '..', '..', 'migrations')]) {
    if (existsSync(candidate)) return resolve(candidate);
  }
  throw new Error(`migrations directory not found near ${here}`);
}

export async function migrate(settings: DatabaseSettings, opts: { direction?: 'up' | 'down'; count?: number; log?: (msg: string) => void } = {}): Promise<string[]> {
  const applied = await runner({
    databaseUrl: settings.url,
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
