// Author: Animesh Kumar Dubey

/**
 * The whole platform at once: real Postgres, Redis and Kafka. Skipped unless all three are set:
 *
 *   DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/mcp_server REDIS_URL=redis://localhost:6379/6 \
 *   KAFKA_BOOTSTRAP_SERVERS=localhost:9092 npm run test:platform
 *
 * Two server instances (two replicas, each with its own pg pool, Redis connection and Kafka clients)
 * share one Postgres schema, one Redis key prefix and one set of topics, all created for this run.
 */
import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';
import type { Admin } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { Client } from '@modelcontextprotocol/sdk/client/index.js';
import type { Services } from '../src/app.js';
import { loadSettings, type Settings } from '../src/config.js';
import { PgClientStore } from '../src/db/clients.js';
import { verifyAuditTable } from '../src/db/audit.js';
import { PgTicketTracker } from '../src/db/tickets.js';
import { SharedProducer } from '../src/events/publisher.js';
import { TicketWorker } from '../src/events/ticketWorker.js';
import { loadKafkaSettings, type KafkaSettings } from '../src/kafka/config.js';
import { createKafkajsClients, kafkaConfig } from '../src/kafka/kafkajs.js';
import type { IncomingMessage, KafkaClients } from '../src/kafka/types.js';
import { Metrics } from '../src/metrics.js';
import { createPlatformServices } from '../src/platform.js';
import { RedisClientCache } from '../src/redis/clientCache.js';
import { RedisRequestDedupe } from '../src/redis/dedupe.js';
import { StubClient } from '../src/llm/stub.js';
import { connectHttp, OPS_KEY, READER_KEY, resultJson, startHttp, testClients } from './helpers.js';
import {
  createTestDatabase,
  createTestRedis,
  DATABASE_URL,
  KAFKA_BROKERS,
  kafkaSecurityEnv,
  REDIS_URL,
  runCleanups,
  runId,
  waitFor,
  type TestDatabase,
  type TestRedis,
} from './integration.js';

const ENABLED = Boolean(DATABASE_URL && REDIS_URL && KAFKA_BROKERS);

describe.skipIf(!ENABLED)('Postgres + Redis + Kafka, two server instances', { timeout: 90_000 }, () => {
  const run = runId('pf').replace(/_/g, '-');
  let db: TestDatabase;
  let redis: TestRedis;
  let kafkaSettings: KafkaSettings;
  let kafkaClients: KafkaClients;
  let admin: Admin;
  const replicas: { services: Services; url: string }[] = [];
  const cleanups: (() => Promise<unknown>)[] = [];
  const mcp = new Map<string, Client>();

  /** One MCP client per (replica, key), reused across calls. */
  async function client(replica: number, key: string): Promise<Client> {
    const id = `${replica}:${key}`;
    let c = mcp.get(id);
    if (!c) {
      c = await connectHttp(replicas[replica]!.url, key);
      mcp.set(id, c);
      cleanups.push(() => c!.close());
    }
    return c;
  }

  const call = async (replica: number, key: string, name: string, args: Record<string, unknown>) =>
    resultJson((await (await client(replica, key)).callTool({ name, arguments: args })) as CallToolResult);

  beforeAll(async () => {
    db = await createTestDatabase('it_pf');
    redis = await createTestRedis();
    // The reader may make 3 calls, then one every 1000 s: whichever replica it calls.
    await new PgClientStore(db.pool).upsert(testClients({ reader: { rateLimit: { capacity: 3, refillPerSecond: 0.001 } } }));

    kafkaSettings = loadKafkaSettings({
      ...kafkaSecurityEnv(),
      KAFKA_ENABLED: 'true',
      KAFKA_BOOTSTRAP_SERVERS: KAFKA_BROKERS!,
      KAFKA_CLIENT_ID: `mcp-${run}`,
      KAFKA_TOPIC_TOOL_CALLS: `${run}.tool-calls`,
      KAFKA_TOPIC_ALERTS: `${run}.alerts`,
      KAFKA_TOPIC_TOOL_CALLS_DLQ: `${run}.tool-calls.dlq`,
      KAFKA_TOPIC_INCIDENT_COMMANDS: `${run}.incident-commands`,
      KAFKA_TOPIC_INCIDENT_EVENTS: `${run}.incident-events`,
      KAFKA_TOPIC_INCIDENT_COMMANDS_DLQ: `${run}.incident-commands.dlq`,
    });
    const { Kafka, logLevel } = await import('kafkajs');
    admin = new Kafka({ ...kafkaConfig(kafkaSettings), clientId: `admin-${run}`, retry: { retries: 2 }, logLevel: logLevel.ERROR }).admin();
    await admin.connect();
    await admin.createTopics({
      waitForLeaders: true,
      topics: Object.values(kafkaSettings.topics).map((topic) => ({ topic, numPartitions: 3, replicationFactor: 1 })),
    });
    kafkaClients = await createKafkajsClients(kafkaSettings);

    for (const name of ['a', 'b']) {
      const settings: Settings = {
        ...loadSettings({}),
        kafka: kafkaSettings,
        database: { ...db.settings, poolMax: 5 },
        redis: redis.settings,
      };
      const services = await createPlatformServices(settings, {
        kafkaClients,
        kafkaStatusGroup: `${run}-status-${name}`,
        llm: new StubClient(),
        log: () => undefined,
      });
      services.kafka!.start();
      const http = await startHttp(services);
      replicas.push({ services, url: http.url });
      cleanups.push(
        () => http.close(),
        () => services.kafka!.close(5000).then(() => services.closeStores()),
      );
    }
  }, 60_000);

  afterAll(async () => {
    await runCleanups(cleanups, 20_000);
    await runCleanups([
      async () => {
        if (!admin) return;
        await admin.deleteTopics({ topics: Object.values(kafkaSettings.topics), timeout: 10_000 }).catch(() => undefined);
        await admin.disconnect();
      },
      async () => db?.drop(),
      async () => redis?.cleanup(),
    ]);
  }, 60_000);

  it('the two replicas share one Redis token bucket per client', async () => {
    const status = { service: 'billing-worker' };
    expect(await call(0, READER_KEY, 'get_service_status', status)).toMatchObject({ status: 'degraded' });
    expect(await call(1, READER_KEY, 'get_service_status', status)).toMatchObject({ status: 'degraded' });
    expect(await call(0, READER_KEY, 'get_service_status', status)).toMatchObject({ status: 'degraded' });
    // Replica b has served one call, but the bucket is shared: the fourth call is refused there.
    const refused = await call(1, READER_KEY, 'get_service_status', status);
    expect(refused).toMatchObject({ error: 'rate_limited', limit: { scope: 'client', capacity: 3 } });
    expect(refused.retry_after_ms).toBeGreaterThan(900_000);
    expect(await call(0, READER_KEY, 'get_service_status', status)).toMatchObject({ error: 'rate_limited' });
    for (const r of replicas) expect(r.services.metrics.value('mcp_rate_limit_redis_failures_total', { fallback: 'local' })).toBe(0);
  });

  it('writes the calls of both replicas into one audit chain in Postgres that verifies', async () => {
    const { rows } = await db.pool.query('SELECT seq, client_id, outcome, client_seq FROM audit_log ORDER BY seq');
    expect(rows.map((r) => [r.seq, r.client_id, r.outcome, r.client_seq])).toEqual([
      [1, 'reader', 'ok', 1],
      [2, 'reader', 'ok', 2],
      [3, 'reader', 'ok', 3],
      [4, 'reader', 'rate_limited', 4],
      [5, 'reader', 'rate_limited', 5],
    ]);
    const verified = await verifyAuditTable(db.pool);
    expect(verified).toMatchObject({ ok: true, entries: 5 });
    for (const r of replicas) {
      const health = await fetch(`${r.url}/health`).then((res) => res.json());
      expect(health).toMatchObject({
        audit: { entries: 5, head_hash: verified.headHash },
        stores: { clients: 'postgres', audit: 'postgres', rate_limit: 'redis', postgres: 'ok', redis: 'ready' },
      });
    }
    // Every audit entry also went to Kafka, from whichever replica wrote it.
    for (const r of replicas) expect(await r.services.kafka!.publisher.flush(10_000)).toBe(true);
    const published = replicas.reduce((n, r) => n + r.services.metrics.value('mcp_kafka_events_published_total', { topic: kafkaSettings.topics.toolCalls }), 0);
    expect(published).toBe(5);
  });

  it('creates the ticket once although the command arrives twice', async () => {
    const metrics = new Metrics();
    const consumer = kafkaClients.consumer(`${run}-worker`);
    const producer = new SharedProducer(kafkaClients.producer());
    cleanups.push(() => consumer.disconnect(), () => producer.disconnect());
    const dedupe = new RedisRequestDedupe(redis.redis, redis.settings.keyPrefix, 3600);
    await new TicketWorker({
      consumer,
      producer,
      tracker: new PgTicketTracker(db.pool),
      topics: kafkaSettings.topics,
      group: `${run}-worker`,
      metrics,
      maxAttempts: 3,
      backoffBaseMs: 100,
      dedupe,
    }).start();

    const queued = await call(0, OPS_KEY, 'create_incident_ticket', {
      service: 'billing-worker',
      severity: 'sev3',
      title: 'Invoice queue backlog',
      reporter_email: 'oncall@tidewell.example',
      dry_run: false,
    });
    expect(queued).toMatchObject({ status: 'queued', dry_run: false });

    // Read the command back from the topic and publish the identical record again: a duplicate,
    // as a producer retry or a replayed partition would deliver it.
    const seen: IncomingMessage[] = [];
    const reader = kafkaClients.consumer(`${run}-reader`);
    cleanups.push(() => reader.disconnect());
    await reader.connect();
    await reader.subscribe([kafkaSettings.topics.incidentCommands], true);
    await reader.run(async (m) => void seen.push(m));
    const original = await waitFor('the command on the topic', () => seen.find((m) => m.headers['request-id'] === queued.request_id));
    await producer.send(kafkaSettings.topics.incidentCommands, [{ key: original.key, value: original.value!, headers: original.headers }]);

    await waitFor('both copies handled', () =>
      metrics.value('mcp_ticket_worker_commands_total', { result: 'created' }) + metrics.value('mcp_ticket_worker_commands_total', { result: 'duplicate' }) === 2 || undefined,
    );
    expect(metrics.value('mcp_ticket_worker_commands_total', { result: 'created' })).toBe(1);
    expect(metrics.value('mcp_ticket_worker_commands_total', { result: 'duplicate' })).toBe(1);
    expect(metrics.value('mcp_ticket_worker_dedupe_total', { source: 'redis' })).toBe(1);

    const tickets = await db.pool.query('SELECT id FROM incident_tickets WHERE request_id = $1', [queued.request_id]);
    expect(tickets.rows).toEqual([{ id: 'INC-3001' }]);
    const request = await db.pool.query('SELECT status, ticket_id, requested_by FROM ticket_requests WHERE request_id = $1', [queued.request_id]);
    expect(request.rows).toEqual([{ status: 'created', ticket_id: 'INC-3001', requested_by: 'ops' }]);
    expect((await dedupe.lookup(queued.request_id))?.id).toBe('INC-3001');

    // The other replica reports the outcome too: each server reads the outcome topic with its own group.
    const status = await waitFor('replica b to see the ticket', async () => {
      const s = await call(1, OPS_KEY, 'get_ticket_request', { request_id: queued.request_id });
      return s.status === 'created' ? s : undefined;
    });
    expect(status.ticket_id).toBe('INC-3001');
  });

  it('a revoked client is refused by both replicas at once (the cached record is dropped)', async () => {
    const cache = new RedisClientCache(redis.redis, redis.settings.keyPrefix, redis.settings.clientCacheTtlSeconds);
    const digest = await new PgClientStore(db.pool).revoke('ops');
    expect(await cache.invalidate([digest!])).toBe(1);
    for (const r of replicas) {
      const res = await fetch(`${r.url}/mcp`, {
        method: 'POST',
        headers: { Authorization: `Bearer ${OPS_KEY}`, 'Content-Type': 'application/json', Accept: 'application/json, text/event-stream' },
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/list' }),
      });
      expect(res.status).toBe(401);
    }
  });
});
