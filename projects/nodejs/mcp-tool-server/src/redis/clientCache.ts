// Author: Animesh Kumar Dubey

/**
 * Short-lived cache of authenticated client records, keyed by key digest:
 *   <prefix>client:<sha256 of the key>  ->  the client record as JSON, EX CLIENT_CACHE_TTL_SECONDS
 * It saves one Postgres query per MCP request. Entries are deleted when a client is revoked or
 * re-seeded; the TTL bounds staleness if a delete is missed. Values are validated when read, and any
 * Redis error is treated as a miss, so the cache can make authentication faster but never looser.
 */
import { clientSchema, type ClientConfig } from '../clients.js';
import type { Redis } from './client.js';

export class RedisClientCache {
  constructor(
    private readonly redis: Pick<Redis, 'get' | 'set' | 'del'>,
    private readonly keyPrefix: string,
    readonly ttlSeconds: number,
  ) {}

  key(digest: string): string {
    return `${this.keyPrefix}client:${digest}`;
  }

  async get(digest: string): Promise<ClientConfig | undefined> {
    try {
      const raw = await this.redis.get(this.key(digest));
      if (!raw) return undefined;
      const parsed = clientSchema.safeParse(JSON.parse(raw));
      return parsed.success && parsed.data.keySha256 === digest ? parsed.data : undefined;
    } catch {
      return undefined;
    }
  }

  async set(digest: string, config: ClientConfig): Promise<void> {
    try {
      await this.redis.set(this.key(digest), JSON.stringify(config), 'EX', this.ttlSeconds);
    } catch {
      // a cache write that fails only costs a database read next time
    }
  }

  /** Throws when Redis cannot be reached, so the revoke command can say the entry may live until its TTL. */
  async invalidate(digests: string[]): Promise<number> {
    if (digests.length === 0) return 0;
    return this.redis.del(...digests.map((d) => this.key(d)));
  }
}
