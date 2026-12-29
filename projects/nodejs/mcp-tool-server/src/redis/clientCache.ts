// Author: Animesh Kumar Dubey

/**
 * Short-lived cache of authenticated client records, keyed by key digest:
 *   <prefix>client:<sha256 of the key>  ->  the client record as JSON, EX CLIENT_CACHE_TTL_SECONDS
 * It saves one Postgres query per MCP request. When a client is revoked or re-seeded its entry is
 * replaced by a "changed" marker, and records are written only where nothing is stored (NX): a request
 * that read the old row just before the change cannot put it back afterwards. The TTL bounds staleness
 * if that is missed. Values are validated when read, and any Redis error is treated as a miss, so the
 * cache can make authentication faster but never looser.
 */
import { clientSchema, type ClientConfig } from '../clients.js';
import type { Redis } from './client.js';

/** Not JSON, so every reader (earlier versions included) treats it as a miss and asks Postgres. */
const CHANGED = 'changed';
/** Longer than any request can hold a row it read: connecting and querying time out well before. */
const CHANGED_SECONDS = 60;

export class RedisClientCache {
  constructor(
    private readonly redis: Pick<Redis, 'get' | 'set'>,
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
      await this.redis.set(this.key(digest), JSON.stringify(config), 'EX', this.ttlSeconds, 'NX');
    } catch {
      // a cache write that fails only costs a database read next time
    }
  }

  /**
   * Drops the records and keeps them from being cached again for a minute. Returns how many there were.
   * Throws when Redis cannot be reached, so the revoke command can say an entry may live until its TTL.
   * GET and SET are two commands because SET has a GET option only from Redis 6.2 on, and Azure Cache
   * for Redis is 6.0; the count is for the message only.
   */
  async invalidate(digests: string[]): Promise<number> {
    const replies = await Promise.all(
      digests.map((d) => Promise.all([this.redis.get(this.key(d)), this.redis.set(this.key(d), CHANGED, 'EX', CHANGED_SECONDS)])),
    );
    return replies.map(([value]) => value).filter((value) => value !== null && value !== CHANGED).length;
  }
}
