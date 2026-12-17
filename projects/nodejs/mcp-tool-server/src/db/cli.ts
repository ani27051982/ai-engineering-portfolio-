// Author: Animesh Kumar Dubey

/**
 * Database commands (DATABASE_URL must be set):
 *
 *   npm run db:migrate                  apply pending migrations (node-pg-migrate, migrations/*.sql)
 *   npm run db:migrate -- down          roll back the last migration
 *   npm run db:seed-clients [-- file]   upsert clients from config/clients.json (or CLIENTS_FILE, or file)
 *   npm run clients -- list             list clients
 *   npm run clients -- revoke <id>      revoke a client and drop its cached record from Redis
 *
 * In the container image: node dist/src/db/cli.js <command> ...
 * Exit codes: 0 done, 1 failed, 2 usage error.
 */
import { loadClients } from '../clients.js';
import { createRedis } from '../redis/client.js';
import { RedisClientCache } from '../redis/clientCache.js';
import { loadRedisSettings } from '../redis/config.js';
import { PgClientStore } from './clients.js';
import { loadDatabaseSettings } from './config.js';
import { migrate } from './migrate.js';
import { createPool } from './pool.js';

const [command, ...args] = process.argv.slice(2);
const db = loadDatabaseSettings();
if (!db) {
  console.error('DATABASE_URL is not set');
  process.exit(2);
}

/** Runs `fn` with the client cache, when REDIS_URL is set. Redis errors are reported, not fatal. */
async function withCache(fn: (cache: RedisClientCache) => Promise<void>): Promise<void> {
  const rs = loadRedisSettings();
  if (!rs) return;
  const redis = createRedis(rs);
  try {
    await redis.connect();
    await fn(new RedisClientCache(redis, rs.keyPrefix, rs.clientCacheTtlSeconds));
  } catch (err) {
    console.warn(`redis: cached client records not dropped (${err instanceof Error ? err.message : String(err)}); they expire within CLIENT_CACHE_TTL_SECONDS (${rs.clientCacheTtlSeconds} s)`);
  } finally {
    redis.disconnect();
  }
}

async function main(): Promise<number> {
  switch (command) {
    case 'migrate': {
      const down = args[0] === 'down';
      const applied = await migrate(db!, down ? { direction: 'down', count: 1 } : {});
      console.log(applied.length === 0 ? 'no migrations to run' : `${down ? 'rolled back' : 'applied'}: ${applied.join(', ')}`);
      return 0;
    }
    case 'seed-clients': {
      const file = args[0] ?? process.env.CLIENTS_FILE ?? 'config/clients.json';
      const clients = loadClients(file);
      const pool = createPool(db!);
      try {
        const result = await new PgClientStore(pool).upsert(clients);
        console.log(`seeded ${clients.length} clients from ${file}: ${result.inserted} inserted, ${result.updated} updated`);
        await withCache(async (cache) => {
          await cache.invalidate(result.digests);
        });
      } finally {
        await pool.end();
      }
      return 0;
    }
    case 'list-clients':
    case 'list': {
      const pool = createPool(db!);
      try {
        for (const c of await new PgClientStore(pool).list()) {
          console.log(`${c.id.padEnd(22)} ${c.disabled ? 'revoked' : 'active '}  ${c.scopes.join(',')}`);
        }
      } finally {
        await pool.end();
      }
      return 0;
    }
    case 'revoke-client':
    case 'revoke': {
      const id = args[0];
      if (!id) {
        console.error('usage: revoke <client id>');
        return 2;
      }
      const pool = createPool(db!);
      try {
        const digest = await new PgClientStore(pool).revoke(id);
        if (!digest) {
          console.error(`no client ${id}`);
          return 1;
        }
        console.log(`revoked ${id}`);
        await withCache(async (cache) => {
          const n = await cache.invalidate([digest]);
          console.log(`dropped ${n} cached record(s)`);
        });
      } finally {
        await pool.end();
      }
      return 0;
    }
    default:
      console.error('usage: cli.js migrate [down] | seed-clients [file] | list | revoke <client id>');
      return 2;
  }
}

process.exitCode = await main().catch((err: unknown) => {
  console.error(err instanceof Error ? err.message : String(err));
  return 1;
});
