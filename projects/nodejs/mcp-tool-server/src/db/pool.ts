// Author: Animesh Kumar Dubey

/** One pg connection pool per process, pinned to the configured schema, and a transaction helper. */
import pg from 'pg';
import { postgresConfig, type DatabaseSettings } from './config.js';

export type Pool = pg.Pool;
export type PoolClient = pg.PoolClient;

// int8 (bigint) arrives as a string by default; audit sequence numbers stay far below 2^53.
pg.types.setTypeParser(pg.types.builtins.INT8, (value) => Number(value));

export function createPool(settings: DatabaseSettings): Pool {
  // TLS as DATABASE_URL's sslmode asks (see postgresConfig).
  const { connectionString, ssl } = postgresConfig(settings.url, settings.caCert);
  const pool = new pg.Pool({
    connectionString,
    ...(ssl !== undefined ? { ssl } : {}),
    max: settings.poolMax,
    // Every connection resolves table names in the configured schema only.
    options: `-c search_path=${settings.schema}`,
    connectionTimeoutMillis: 5_000,
    idleTimeoutMillis: 30_000,
    application_name: 'mcp-tool-server',
  });
  // An idle client that loses its connection emits 'error' on the pool; without a listener that
  // would crash the process. The next query gets a fresh connection.
  pool.on('error', (err) => console.warn(`postgres pool: idle client error: ${err.message}`));
  return pool;
}

/** Runs `fn` in a transaction on one pooled connection: COMMIT when it returns, ROLLBACK when it throws. */
export async function withTransaction<T>(pool: Pool, fn: (client: PoolClient) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw err;
  } finally {
    client.release();
  }
}
