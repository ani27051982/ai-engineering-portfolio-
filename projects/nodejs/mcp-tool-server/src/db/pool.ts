// Author: Animesh Kumar Dubey

/** One pg connection pool per process, pinned to the configured schema, and transaction helpers. */
import pg from 'pg';
import { postgresConfig, type DatabaseSettings } from './config.js';

export type Pool = pg.Pool;
export type PoolClient = pg.PoolClient;

// int8 (bigint) arrives as a string by default; audit sequence numbers stay far below 2^53.
pg.types.setTypeParser(pg.types.builtins.INT8, (value) => Number(value));

/**
 * Limits on every statement, so a database host that vanished without closing its connections cannot
 * hang a call, and a replica that vanished cannot keep the audit head locked for the others.
 */
const STATEMENT_TIMEOUT_MS = 10_000;
const IDLE_IN_TRANSACTION_MS = 15_000;

export function createPool(settings: DatabaseSettings): Pool {
  // TLS as DATABASE_URL's sslmode asks (see postgresConfig).
  const { connectionString, ssl } = postgresConfig(settings.url, settings.caCert);
  const pool = new pg.Pool({
    connectionString,
    ...(ssl !== undefined ? { ssl } : {}),
    max: settings.poolMax,
    // Every connection resolves table names in the configured schema only.
    options: `-c search_path=${settings.schema} -c statement_timeout=${STATEMENT_TIMEOUT_MS} -c idle_in_transaction_session_timeout=${IDLE_IN_TRANSACTION_MS}`,
    connectionTimeoutMillis: 5_000,
    // The client's own limit, for when the server cannot say that the statement timed out.
    query_timeout: STATEMENT_TIMEOUT_MS + 2_000,
    keepAlive: true,
    idleTimeoutMillis: 30_000,
    application_name: 'mcp-tool-server',
  });
  // An idle client that loses its connection emits 'error' on the pool; without a listener that
  // would crash the process. The next query gets a fresh connection.
  pool.on('error', (err) => console.warn(`postgres pool: idle client error: ${err.message}`));
  return pool;
}

/** Runs `fn` in a transaction on one pooled connection: COMMIT when it returns, ROLLBACK when it throws. */
export async function withTransaction<T>(pool: Pool, fn: (client: PoolClient) => Promise<T>, begin = 'BEGIN'): Promise<T> {
  const client = await pool.connect();
  let unusable = false;
  // The pool listens for errors only while a connection is idle. Without a listener here, a database
  // that restarts in the middle of a transaction would end this process. The query itself rejects too.
  const lost = (): void => void (unusable = true);
  client.on('error', lost);
  try {
    await client.query(begin);
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    // A connection that cannot even roll back is closed, not handed to the next caller.
    await client.query('ROLLBACK').catch(() => (unusable = true));
    throw err;
  } finally {
    client.off('error', lost);
    client.release(unusable);
  }
}

/** One unchanging view of the database for several reads, whatever other connections commit meanwhile. */
export function withSnapshot<T>(pool: Pool, fn: (client: PoolClient) => Promise<T>): Promise<T> {
  return withTransaction(pool, fn, 'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
}
