// Author: Animesh Kumar Dubey

/**
 * Integration tests against a real Redis. Skipped unless REDIS_URL is set:
 *
 *   REDIS_URL=redis://localhost:6379/6 npm run test:integration
 *
 * Every connection uses a key prefix of its own, and only keys under it are deleted afterwards.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { hashKey, type ClientConfig } from '../src/clients.js';
import { DbAuthenticator, type PgClientStore } from '../src/db/clients.js';
import { SharedProducer } from '../src/events/publisher.js';
import { FileTicketTracker, TicketWorker } from '../src/events/ticketWorker.js';
import { loadKafkaSettings } from '../src/kafka/config.js';
import { InMemoryKafka } from '../src/kafka/memory.js';
import { Metrics } from '../src/metrics.js';
import { RateLimiter } from '../src/rateLimit.js';
import { RedisClientCache } from '../src/redis/clientCache.js';
import { createRedis } from '../src/redis/client.js';
import { RedisRequestDedupe } from '../src/redis/dedupe.js';
import { RedisRateLimiter } from '../src/redis/rateLimit.js';
import { makeServices, OPS_KEY, principalFor, READER_KEY, resultJson, tempDir, testClients } from './helpers.js';
import { createTestRedis, REDIS_URL, type TestRedis } from './integration.js';
import { join } from 'node:path';

const DEFAULTS = { capacity: 20, refillPerSecond: 2 };

describe.skipIf(!REDIS_URL)('Redis integration', { timeout: 30_000 }, () => {
  let r: TestRedis;
  let second: TestRedis['redis'];

  beforeAll(async () => {
    r = await createTestRedis();
    second = createRedis(r.settings);
    await second.connect();
  });

  afterAll(async () => {
    second?.disconnect();
    await r?.cleanup();
  });

  const limiterOn = (redis: TestRedis['redis'], metrics?: Metrics) =>
    new RedisRateLimiter(redis, r.settings.keyPrefix, DEFAULTS, 'local', new RateLimiter(DEFAULTS), metrics);

  it('shares one token bucket between two limiters on separate connections (two replicas)', async () => {
    const services = makeServices({ clients: testClients({ reader: { rateLimit: { capacity: 3, refillPerSecond: 0.01 } } }) });
    const reader = principalFor(services, 'reader');
    const a = limiterOn(r.redis);
    const b = limiterOn(second);
    const decisions = [await a.check(reader, 'get_service_status'), await b.check(reader, 'get_service_status'), await a.check(reader, 'get_service_status')];
    expect(decisions.every((d) => d.allowed)).toBe(true);
    const refused = await b.check(reader, 'get_service_status');
    expect(refused).toMatchObject({ allowed: false, scope: 'client', limit: { capacity: 3, refillPerSecond: 0.01 } });
    if (!refused.allowed) expect(refused.retryAfterMs).toBeGreaterThan(90_000); // one token at 0.01/s is 100 s away

    const [key] = a.bucketKeys(reader, 'get_service_status');
    const ttl = await r.redis.pttl(key!);
    expect(ttl).toBeGreaterThan(0);
    expect(ttl).toBeLessThanOrEqual(301_000); // capacity / refill = 300 s, plus 1 s
  });

  it('reads bucket levels for the admin API without taking a token, as both replicas see them', async () => {
    const services = makeServices({
      clients: testClients({
        ops: { id: 'ops-levels', rateLimit: { capacity: 4, refillPerSecond: 0.001 }, toolRateLimits: { summarize_incident: { capacity: 2, refillPerSecond: 0.001 } } },
      }),
    });
    const ops = principalFor(services, 'ops');
    const a = limiterOn(r.redis);
    const b = limiterOn(second);
    const full = await a.levels(ops);
    expect(full).toEqual([
      { scope: 'client', capacity: 4, refillPerSecond: 0.001, tokens: 4 },
      { scope: 'tool', tool: 'summarize_incident', capacity: 2, refillPerSecond: 0.001, tokens: 2 },
    ]);
    expect(await a.levels(ops)).toEqual(full); // reading took nothing

    await a.check(ops, 'summarize_incident');
    await b.check(ops, 'get_service_status');
    const levels = await b.levels(ops);
    expect(levels[0]!.tokens).toBeGreaterThanOrEqual(2);
    expect(levels[0]!.tokens).toBeLessThan(2.1);
    expect(levels[1]!.tokens).toBeGreaterThanOrEqual(1);
    expect(levels[1]!.tokens).toBeLessThan(1.1);
  });

  it('is atomic: 50 concurrent checks against a bucket of 10 let exactly 10 through', async () => {
    const services = makeServices({ clients: testClients({ ops: { rateLimit: { capacity: 10, refillPerSecond: 0.001 } } }) });
    const ops = principalFor(services, 'ops');
    const limiters = [limiterOn(r.redis), limiterOn(second)];
    const results = await Promise.all(Array.from({ length: 50 }, (_, i) => limiters[i % 2]!.check(ops, 'search_runbooks')));
    expect(results.filter((d) => d.allowed)).toHaveLength(10);
  });

  it('a refusal by the tool bucket does not drain the client bucket', async () => {
    const services = makeServices({
      clients: testClients({
        reader: {
          id: 'reader2',
          rateLimit: { capacity: 5, refillPerSecond: 0.001 },
          toolRateLimits: { query_metrics: { capacity: 2, refillPerSecond: 0.001 } },
        },
      }),
    });
    const reader = principalFor(services, 'reader');
    const limiter = limiterOn(r.redis);
    expect((await limiter.check(reader, 'query_metrics')).allowed).toBe(true);
    expect((await limiter.check(reader, 'query_metrics')).allowed).toBe(true);
    expect(await limiter.check(reader, 'query_metrics')).toMatchObject({ allowed: false, scope: 'tool' });
    // 2 of 5 client tokens were used; the refused call took none.
    for (let i = 0; i < 3; i++) expect((await limiter.check(reader, 'get_service_status')).allowed).toBe(true);
    expect(await limiter.check(reader, 'get_service_status')).toMatchObject({ allowed: false, scope: 'client' });
  });

  it('refills over time, using the Redis clock', async () => {
    const services = makeServices({ clients: testClients({ reader: { id: 'reader3', rateLimit: { capacity: 1, refillPerSecond: 20 } } }) });
    const reader = principalFor(services, 'reader');
    const limiter = limiterOn(r.redis);
    expect((await limiter.check(reader, 'x')).allowed).toBe(true);
    const refused = await limiter.check(reader, 'x');
    expect(refused.allowed).toBe(false);
    await new Promise((resolve) => setTimeout(resolve, 80));
    expect((await limiter.check(reader, 'x')).allowed).toBe(true);
  });

  it('the gateway answers rate_limited from the shared bucket', async () => {
    const services = makeServices({
      clients: testClients({ reader: { id: 'reader4', rateLimit: { capacity: 1, refillPerSecond: 0.01 } } }),
      limiter: limiterOn(r.redis),
    });
    const reader = principalFor(services, 'reader');
    expect((await services.gateway.call(reader, 'test', 'get_service_status', { service: 'billing-worker' })).isError).toBeUndefined();
    const refused = resultJson(await services.gateway.call(reader, 'test', 'get_service_status', { service: 'billing-worker' }));
    expect(refused).toMatchObject({ error: 'rate_limited', limit: { scope: 'client', capacity: 1 } });
  });

  it('caches client records with a TTL, and drops them on invalidation', async () => {
    const clients = testClients();
    let lookups = 0;
    const store = {
      findByDigest: async (digest: string): Promise<ClientConfig | undefined> => {
        lookups += 1;
        return clients.find((c) => c.keySha256 === digest);
      },
      count: async () => clients.length,
    } as unknown as PgClientStore;
    const cache = new RedisClientCache(r.redis, r.settings.keyPrefix, 60);
    const metrics = new Metrics();
    const auth = new DbAuthenticator(store, cache, metrics);

    expect((await auth.authenticate(OPS_KEY))?.clientId).toBe('ops');
    expect((await auth.authenticate(OPS_KEY))?.clientId).toBe('ops');
    expect(lookups).toBe(1);
    expect(metrics.value('mcp_client_cache_total', { result: 'hit' })).toBe(1);
    const ttl = await r.redis.ttl(cache.key(hashKey(OPS_KEY)));
    expect(ttl).toBeGreaterThan(50);
    expect(ttl).toBeLessThanOrEqual(60);

    // Revoke: the database says disabled, the cache entry is replaced by a marker, the next request is refused.
    clients.find((c) => c.id === 'ops')!.disabled = true;
    expect(await cache.invalidate([hashKey(OPS_KEY)])).toBe(1);
    expect(await auth.authenticate(OPS_KEY)).toBeUndefined();
    expect(lookups).toBe(2);
    // Not cached again: a marker keeps a request that read the old row from putting it back.
    expect(await r.redis.get(cache.key(hashKey(OPS_KEY)))).toBe('changed');
    await cache.set(hashKey(OPS_KEY), { ...clients.find((c) => c.id === 'ops')!, disabled: false });
    expect(await cache.get(hashKey(OPS_KEY))).toBeUndefined();
    expect(await r.redis.ttl(cache.key(hashKey(OPS_KEY)))).toBeGreaterThan(50);

    // A corrupted entry is ignored, not trusted.
    await r.redis.set(cache.key(hashKey(READER_KEY)), '{"id":"reader","scopes":["incidents:write"]}');
    expect((await auth.authenticate(READER_KEY))?.scopes.has('incidents:write')).toBe(false);
  });

  it('the ticket worker recognises a duplicate command from the Redis dedupe key', async () => {
    const kafka = new InMemoryKafka();
    const settings = loadKafkaSettings({ KAFKA_ENABLED: 'true' });
    const metrics = new Metrics();
    const dedupe = new RedisRequestDedupe(r.redis, r.settings.keyPrefix, 3600);
    const tracker = new FileTicketTracker(join(tempDir(), 'tickets.jsonl'));
    await new TicketWorker({
      consumer: kafka.consumer('worker'),
      producer: new SharedProducer(kafka.producer()),
      tracker,
      topics: settings.topics,
      group: 'worker',
      metrics,
      maxAttempts: 2,
      backoffBaseMs: 1,
      dedupe,
    }).start();
    const cmd = {
      schema_version: 1,
      event_type: 'incident.requested',
      request_id: 'req-00000000-0000-4000-8000-000000000042',
      requested_at: '2026-12-16T05:00:00.000Z',
      requested_by: 'ops',
      service: 'billing-worker',
      severity: 'sev3',
      title: 'Invoice queue backlog',
      description: '',
    };
    const message = { key: cmd.service, value: JSON.stringify(cmd), headers: { 'schema-version': '1', 'event-type': 'incident.requested' } };
    const producer = new SharedProducer(kafka.producer());
    await producer.send(settings.topics.incidentCommands, [message]);
    await producer.send(settings.topics.incidentCommands, [message]);
    await kafka.drainAll();
    expect(metrics.value('mcp_ticket_worker_commands_total', { result: 'created' })).toBe(1);
    expect(metrics.value('mcp_ticket_worker_dedupe_total', { source: 'redis' })).toBe(1);
    expect(tracker.size).toBe(1);
    expect((await dedupe.lookup(cmd.request_id))?.id).toBe('INC-3001');
    expect(await r.redis.ttl(dedupe.key(cmd.request_id))).toBeGreaterThan(3500);
    // NX: a later write for the same request never replaces the first record.
    await dedupe.remember({ ...(await dedupe.lookup(cmd.request_id))!, id: 'INC-9999' });
    expect((await dedupe.lookup(cmd.request_id))?.id).toBe('INC-3001');
  });

  it('every key written is under the run prefix', async () => {
    const keys = await r.keys();
    expect(keys.length).toBeGreaterThan(0);
    expect(keys.every((k) => k.startsWith(r.settings.keyPrefix))).toBe(true);
  });
});
