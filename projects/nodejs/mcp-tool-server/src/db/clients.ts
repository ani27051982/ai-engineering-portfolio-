// Author: Animesh Kumar Dubey

/**
 * Clients in Postgres. The clients table replaces config/clients.json as the source of truth; the
 * file is only the input of `db:seed-clients`. A presented key is hashed and looked up by its digest
 * through the unique index on key_sha256: the digest of a 32-byte random key reveals nothing, so an
 * indexed lookup does not need the constant-time scan the file registry uses.
 */
import { clientSchema, hashKey, toPrincipal, type Authenticator, type ClientConfig, type Principal } from '../clients.js';
import type { Metrics } from '../metrics.js';
import type { RedisClientCache } from '../redis/clientCache.js';
import { withTransaction, type Pool } from './pool.js';

interface ClientRow {
  id: string;
  description: string;
  key_sha256: string;
  scopes: string[];
  allowed_tools: string[] | null;
  rate_capacity: number | null;
  rate_refill_per_sec: number | null;
  tool_rate_limits: Record<string, { capacity: number; refillPerSecond: number }>;
  revoked: boolean;
}

const COLUMNS = 'id, description, key_sha256, scopes, allowed_tools, rate_capacity, rate_refill_per_sec, tool_rate_limits, revoked';

/** A row as the same ClientConfig the file uses; revoked maps to disabled. Validated like the file. */
export function rowToConfig(row: ClientRow): ClientConfig {
  return clientSchema.parse({
    id: row.id,
    description: row.description,
    keySha256: row.key_sha256,
    scopes: row.scopes,
    ...(row.allowed_tools ? { allowedTools: row.allowed_tools } : {}),
    disabled: row.revoked,
    ...(row.rate_capacity !== null && row.rate_refill_per_sec !== null
      ? { rateLimit: { capacity: row.rate_capacity, refillPerSecond: row.rate_refill_per_sec } }
      : {}),
    toolRateLimits: row.tool_rate_limits,
  });
}

export class PgClientStore {
  constructor(private readonly pool: Pool) {}

  async findByDigest(digest: string): Promise<ClientConfig | undefined> {
    const { rows } = await this.pool.query<ClientRow>(`SELECT ${COLUMNS} FROM clients WHERE key_sha256 = $1`, [digest]);
    return rows[0] ? rowToConfig(rows[0]) : undefined;
  }

  async list(): Promise<ClientConfig[]> {
    const { rows } = await this.pool.query<ClientRow>(`SELECT ${COLUMNS} FROM clients ORDER BY id`);
    return rows.map(rowToConfig);
  }

  async count(): Promise<number> {
    const { rows } = await this.pool.query<{ n: number }>('SELECT count(*)::int AS n FROM clients');
    return rows[0]?.n ?? 0;
  }

  /**
   * Inserts or updates clients from the file, in one transaction. A seed never un-revokes: a client
   * revoked in the database stays revoked even if the file says it is enabled. Returns the digests
   * whose cached records must be dropped (old and new, in case a key was rotated).
   */
  async upsert(clients: ClientConfig[]): Promise<{ inserted: number; updated: number; digests: string[] }> {
    return withTransaction(this.pool, async (c) => {
      let inserted = 0;
      let updated = 0;
      const digests: string[] = [];
      for (const cl of clients) {
        const before = await c.query<{ key_sha256: string }>('SELECT key_sha256 FROM clients WHERE id = $1', [cl.id]);
        if (before.rows[0]) digests.push(before.rows[0].key_sha256);
        const { rows } = await c.query<{ inserted: boolean }>(
          `INSERT INTO clients (id, description, key_sha256, scopes, allowed_tools, rate_capacity, rate_refill_per_sec,
                                tool_rate_limits, revoked, revoked_at)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, CASE WHEN $9 THEN now() END)
           ON CONFLICT (id) DO UPDATE SET
             description = EXCLUDED.description,
             key_sha256 = EXCLUDED.key_sha256,
             scopes = EXCLUDED.scopes,
             allowed_tools = EXCLUDED.allowed_tools,
             rate_capacity = EXCLUDED.rate_capacity,
             rate_refill_per_sec = EXCLUDED.rate_refill_per_sec,
             tool_rate_limits = EXCLUDED.tool_rate_limits,
             revoked = clients.revoked OR EXCLUDED.revoked,
             revoked_at = COALESCE(clients.revoked_at, EXCLUDED.revoked_at),
             updated_at = now()
           RETURNING (xmax = 0) AS inserted`,
          [
            cl.id,
            cl.description,
            cl.keySha256,
            cl.scopes,
            cl.allowedTools ?? null,
            cl.rateLimit?.capacity ?? null,
            cl.rateLimit?.refillPerSecond ?? null,
            JSON.stringify(cl.toolRateLimits),
            cl.disabled,
          ],
        );
        if (rows[0]?.inserted) inserted += 1;
        else updated += 1;
        digests.push(cl.keySha256);
      }
      return { inserted, updated, digests: [...new Set(digests)] };
    });
  }

  /** Marks a client revoked. Returns its key digest (to drop the cached record), or undefined if unknown. */
  async revoke(id: string): Promise<string | undefined> {
    const { rows } = await this.pool.query<{ key_sha256: string }>(
      `UPDATE clients SET revoked = true, revoked_at = COALESCE(revoked_at, now()), updated_at = now()
       WHERE id = $1 RETURNING key_sha256`,
      [id],
    );
    return rows[0]?.key_sha256;
  }
}

/**
 * Authentication against Postgres with a short-lived Redis cache of client records in front.
 * Only enabled clients are cached; revoking a client deletes its cache entry, and the TTL bounds how
 * long a missed delete can keep a revoked key working. Cache errors fall through to Postgres.
 */
export class DbAuthenticator implements Authenticator {
  readonly backend = 'postgres' as const;

  constructor(
    private readonly store: PgClientStore,
    private readonly cache?: RedisClientCache,
    private readonly metrics?: Metrics,
  ) {}

  async authenticate(presentedKey: string): Promise<Principal | undefined> {
    const digest = hashKey(presentedKey);
    let config = await this.cache?.get(digest);
    if (config) {
      this.metrics?.inc('mcp_client_cache_total', 'Client record lookups by cache result', { result: 'hit' });
    } else {
      if (this.cache) this.metrics?.inc('mcp_client_cache_total', 'Client record lookups by cache result', { result: 'miss' });
      config = await this.store.findByDigest(digest);
      if (config && !config.disabled) await this.cache?.set(digest, config);
    }
    if (!config || config.disabled) return undefined;
    return toPrincipal(config);
  }

  count(): Promise<number> {
    return this.store.count();
  }

  list(): Promise<ClientConfig[]> {
    return this.store.list();
  }
}
