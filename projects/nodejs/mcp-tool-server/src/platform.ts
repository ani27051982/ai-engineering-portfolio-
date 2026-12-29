// Author: Animesh Kumar Dubey

/**
 * Builds the services with the platform stores the environment asks for:
 *
 *   DATABASE_URL  Postgres for clients, the audit chain and tickets (migrations run on start unless
 *                 DB_MIGRATE_ON_START=false)
 *   REDIS_URL     shared token buckets for rate limiting, and (with Postgres) a client record cache
 *
 * With neither set it returns exactly what createServices returns: the clients file, the JSON Lines
 * audit log, in-memory buckets and tickets.
 */
import { createServices, type ServiceOverrides, type Services } from './app.js';
import type { Settings } from './config.js';
import { DbAuthenticator, PgClientStore } from './db/clients.js';
import { PgAuditStore } from './db/audit.js';
import { migrate } from './db/migrate.js';
import { createPool, type Pool } from './db/pool.js';
import { PgTicketStore } from './db/tickets.js';
import { Metrics } from './metrics.js';
import { RateLimiter } from './rateLimit.js';
import { RedisClientCache } from './redis/clientCache.js';
import { connectRedis, createRedis, type Redis } from './redis/client.js';
import { RedisRateLimiter } from './redis/rateLimit.js';

export interface PlatformResources {
  pool?: Pool;
  redis?: Redis;
}

export async function createPlatformServices(
  settings: Settings,
  overrides: ServiceOverrides & { log?: (msg: string) => void } = {},
): Promise<Services & { resources: PlatformResources }> {
  const log = overrides.log ?? ((msg: string) => console.log(msg));
  const metrics = overrides.metrics ?? new Metrics();
  const resources: PlatformResources = {};
  const stores: ServiceOverrides = {};

  if (settings.database) {
    if (settings.database.migrateOnStart) {
      const applied = await migrate(settings.database);
      if (applied.length > 0) log(`postgres: applied migrations ${applied.join(', ')}`);
    }
    const pool = createPool(settings.database);
    resources.pool = pool;
    stores.audit = new PgAuditStore(pool);
    stores.tickets = new PgTicketStore(pool);
  }

  if (settings.redis) {
    const redis = createRedis(settings.redis);
    resources.redis = redis;
    if (!(await connectRedis(redis))) log(`redis: not reachable at start; rate limits use the "${settings.redis.rateLimitFailure}" fallback until it is`);
    const defaults = { capacity: settings.defaultRateCapacity, refillPerSecond: settings.defaultRatePerSecond };
    stores.limiter = new RedisRateLimiter(
      redis,
      settings.redis.keyPrefix,
      defaults,
      settings.redis.rateLimitFailure,
      new RateLimiter(defaults, overrides.clock),
      metrics,
    );
  }

  if (resources.pool) {
    const cache =
      resources.redis && settings.redis?.clientCache
        ? new RedisClientCache(resources.redis, settings.redis.keyPrefix, settings.redis.clientCacheTtlSeconds)
        : undefined;
    const clientStore = new PgClientStore(resources.pool);
    stores.auth = new DbAuthenticator(clientStore, cache, metrics);
    const n = await clientStore.count();
    if (n === 0) log('postgres: the clients table is empty; run `npm run db:seed-clients` (every key gets 401 until then)');
  }

  const { pool, redis } = resources;
  const services = createServices(settings, {
    ...stores,
    ...overrides,
    metrics,
    ...(pool || redis
      ? {
          storeHealth: async () => ({
            ...(pool ? { postgres: await pool.query('SELECT 1').then(() => 'ok', (err: Error) => (console.error('health: postgres:', err), 'error')) } : {}),
            ...(redis ? { redis: redis.status } : {}),
          }),
        }
      : {}),
    closeStores: async () => {
      redis?.disconnect();
      await pool?.end();
    },
  });
  return { ...services, resources };
}
