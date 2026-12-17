// Author: Animesh Kumar Dubey

/**
 * Offline tests for the Postgres and Redis code paths that do not need a server: settings, the
 * rate limiter's behaviour when Redis fails, the audit write failure path, the caches' handling of
 * errors and bad data, and the migration files themselves.
 */
import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { hashKey, type ClientConfig } from '../src/clients.js';
import { loadSettings } from '../src/config.js';
import { DbAuthenticator, type PgClientStore } from '../src/db/clients.js';
import { migrationsDir } from '../src/db/migrate.js';
import { withChange } from '../src/events/verifier.js';
import { Metrics } from '../src/metrics.js';
import { RateLimiter } from '../src/rateLimit.js';
import { LuaScript } from '../src/redis/client.js';
import { RedisClientCache } from '../src/redis/clientCache.js';
import { RedisRequestDedupe } from '../src/redis/dedupe.js';
import { RedisRateLimiter } from '../src/redis/rateLimit.js';
import { makeServices, OPS_KEY, principalFor, READER_KEY, resultJson, testClients } from './helpers.js';
import type { AuditStore } from '../src/audit.js';

const down = () => Promise.reject(new Error('Connection is closed.'));
const deadRedis = { evalsha: down, eval: down, get: down, set: down, del: down } as never;

describe('platform settings', () => {
  it('uses no Postgres and no Redis unless their URLs are set', () => {
    const s = loadSettings({});
    expect(s.database).toBeUndefined();
    expect(s.redis).toBeUndefined();
  });

  it('reads Postgres and Redis settings with defaults, and rejects bad values', () => {
    const s = loadSettings({ DATABASE_URL: 'postgresql://u:p@db:5432/mcp_server', REDIS_URL: 'redis://cache:6379/6' });
    expect(s.database).toEqual({ url: 'postgresql://u:p@db:5432/mcp_server', schema: 'public', poolMax: 10, migrateOnStart: true });
    expect(s.redis).toMatchObject({ keyPrefix: 'mcp:', commandTimeoutMs: 250, clientCacheTtlSeconds: 60, rateLimitFailure: 'local', clientCache: true });
    expect(() => loadSettings({ DATABASE_URL: 'postgresql://x', DATABASE_SCHEMA: 'Robert"; drop' })).toThrow(/DATABASE_SCHEMA/);
    expect(() => loadSettings({ REDIS_URL: 'redis://x', RATE_LIMIT_REDIS_FAILURE: 'maybe' })).toThrow(/RATE_LIMIT_REDIS_FAILURE/);
    expect(() => loadSettings({ DATABASE_URL: 'postgresql://x', DB_MIGRATE_ON_START: 'sometimes' })).toThrow(/DB_MIGRATE_ON_START/);
  });
});

describe('Redis rate limiter when Redis is down', () => {
  const setup = (mode: 'local' | 'open' | 'closed') => {
    const metrics = new Metrics();
    const defaults = { capacity: 20, refillPerSecond: 2 };
    const limiter = new RedisRateLimiter(deadRedis, 'mcp:', defaults, mode, new RateLimiter(defaults), metrics);
    const services = makeServices({ clients: testClients({ reader: { rateLimit: { capacity: 2, refillPerSecond: 0.01 } } }), limiter, metrics });
    return { services, metrics, reader: principalFor(services, 'reader') };
  };

  it('local (default): each replica enforces the limits with its own buckets', async () => {
    const { services, metrics, reader } = setup('local');
    const call = () => services.gateway.call(reader, 'test', 'get_service_status', { service: 'billing-worker' });
    expect((await call()).isError).toBeUndefined();
    expect((await call()).isError).toBeUndefined();
    expect(resultJson(await call())).toMatchObject({ error: 'rate_limited', limit: { capacity: 2 } });
    expect(metrics.value('mcp_rate_limit_redis_failures_total', { fallback: 'local' })).toBe(3);
  });

  it('open: calls go through without a limit', async () => {
    const { services, reader } = setup('open');
    for (let i = 0; i < 5; i++) {
      expect((await services.gateway.call(reader, 'test', 'get_service_status', { service: 'billing-worker' })).isError).toBeUndefined();
    }
  });

  it('closed: calls are refused with rate_limiter_unavailable and audited as rate_limited', async () => {
    const { services, reader } = setup('closed');
    const result = resultJson(await services.gateway.call(reader, 'test', 'get_service_status', { service: 'billing-worker' }));
    expect(result).toMatchObject({ error: 'rate_limiter_unavailable', retry_after_ms: 1000 });
    const entry = JSON.parse(readFileSync(services.auditLog.path, 'utf8').trim());
    expect(entry).toMatchObject({ outcome: 'rate_limited', reason: 'limiter_unavailable' });
  });

  it('loads the script with EVAL when Redis answers NOSCRIPT', async () => {
    const calls: string[] = [];
    const redis = {
      evalsha: async () => {
        calls.push('evalsha');
        throw new Error('NOSCRIPT No matching script. Please use EVAL.');
      },
      eval: async () => {
        calls.push('eval');
        return [1, 0, 0];
      },
    } as never;
    const script = new LuaScript('return {1, 0, 0}');
    expect(await script.run(redis, ['k'], [1, 1])).toEqual([1, 0, 0]);
    expect(calls).toEqual(['evalsha', 'eval']);
    expect(script.sha).toMatch(/^[0-9a-f]{40}$/);
  });

  it('puts both buckets of a call in one Redis Cluster slot with a hash tag', () => {
    const services = makeServices({ clients: testClients({ ops: { toolRateLimits: { summarize_incident: { capacity: 3, refillPerSecond: 0.05 } } } }) });
    const limiter = new RedisRateLimiter(deadRedis, 'mcp:', { capacity: 1, refillPerSecond: 1 }, 'local', new RateLimiter({ capacity: 1, refillPerSecond: 1 }));
    expect(limiter.bucketKeys(principalFor(services, 'ops'), 'summarize_incident')).toEqual([
      'mcp:rl:{ops}:client',
      'mcp:rl:{ops}:tool:summarize_incident',
    ]);
  });
});

describe('audit store failures', () => {
  it('withholds the result with audit_unavailable when the audit entry cannot be written', async () => {
    const failing: AuditStore = {
      backend: 'postgres',
      entries: 0,
      appendLinked: () => Promise.reject(new Error('connection refused')),
      status: () => ({ entries: 0, head_hash: '0'.repeat(64) }),
      recent: () => [],
      verify: () => ({ ok: true, entries: 0, headHash: '0'.repeat(64) }),
    };
    const metrics = new Metrics();
    const services = makeServices({ audit: failing, metrics });
    const result = await services.gateway.call(principalFor(services, 'reader'), 'test', 'get_service_status', { service: 'billing-worker' });
    expect(resultJson(result)).toEqual({ error: 'audit_unavailable', message: 'The call could not be audited, so its result is withheld; retry later' });
    expect(result.structuredContent).toBeUndefined();
    expect(metrics.value('mcp_audit_write_failures_total', { backend: 'postgres' })).toBe(1);
  });
});

describe('client cache and dedupe when Redis fails or holds bad data', () => {
  const clients = testClients();
  const store = {
    findByDigest: async (digest: string): Promise<ClientConfig | undefined> => clients.find((c) => c.keySha256 === digest),
    count: async () => clients.length,
  } as unknown as PgClientStore;

  it('authenticates from Postgres when the cache cannot be reached', async () => {
    const auth = new DbAuthenticator(store, new RedisClientCache(deadRedis, 'mcp:', 60));
    expect((await auth.authenticate(OPS_KEY))?.clientId).toBe('ops');
    expect(await auth.authenticate('test-unknown-key-0009')).toBeUndefined();
  });

  it('ignores a cached record whose digest does not match the key', async () => {
    const reader = clients.find((c) => c.id === 'reader')!;
    const fake = { get: async () => JSON.stringify({ ...clients.find((c) => c.id === 'ops')!, keySha256: reader.keySha256.replace(/^./, '0') }) } as never;
    expect(await new RedisClientCache(fake, 'mcp:', 60).get(hashKey(READER_KEY))).toBeUndefined();
  });

  it('dedupe lookups fail open to the tracker, and remember never throws', async () => {
    const dedupe = new RedisRequestDedupe(deadRedis, 'mcp:', 60);
    expect(await dedupe.lookup('req-1')).toBeUndefined();
    await expect(dedupe.remember({ id: 'INC-3001', request_id: 'req-1' } as never)).resolves.toBeUndefined();
  });
});

describe('verifier state and migrations', () => {
  it('withChange moves the client head and adds one usage count', () => {
    const before = { clients: { a: { client_seq: 1, hash: 'h1', entry_seq: 1 } }, usage: { a: { ok: 1 } } };
    const after = withChange(before, { client: 'a', state: { client_seq: 2, hash: 'h2', entry_seq: 5 }, outcome: 'denied' });
    expect(after).toEqual({ clients: { a: { client_seq: 2, hash: 'h2', entry_seq: 5 } }, usage: { a: { ok: 1, denied: 1 } } });
    expect(before.usage.a).toEqual({ ok: 1 });
  });

  it('migration files are numbered in order and each has an up and a down section', () => {
    const dir = migrationsDir();
    const files = readdirSync(dir).filter((f) => f.endsWith('.sql'));
    expect(files).toEqual([...files].sort());
    expect(files.length).toBeGreaterThanOrEqual(4);
    for (const f of files) {
      const sql = readFileSync(join(dir, f), 'utf8');
      expect(sql, f).toMatch(/^-- Up Migration/m);
      expect(sql, f).toMatch(/^-- Down Migration/m);
    }
  });
});
