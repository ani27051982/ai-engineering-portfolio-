// Author: Animesh Kumar Dubey

/**
 * Integration tests against a real Kafka broker. Skipped unless KAFKA_BOOTSTRAP_SERVERS is set:
 *
 *   KAFKA_BOOTSTRAP_SERVERS=localhost:9092 npm run test:kafka
 *
 * Every run creates its own topics (3 partitions each) and consumer groups, so reruns against the
 * same broker do not collide. Connection timeouts are short so a missing broker fails fast.
 */
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';
import type { Admin } from 'kafkajs';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { AuditEntry } from '../src/audit.js';
import { SharedProducer } from '../src/events/publisher.js';
import { auditAlertSchema, decodeMessage, encodeMessage, toolCalledSchema } from '../src/events/schemas.js';
import { FileTicketTracker, TicketWorker } from '../src/events/ticketWorker.js';
import { toolCalledEvent } from '../src/events/toolCalls.js';
import { AuditChainVerifier, AuditVerifierService } from '../src/events/verifier.js';
import { loadKafkaSettings, type KafkaSettings } from '../src/kafka/config.js';
import { createKafkajsClients, kafkaConfig } from '../src/kafka/kafkajs.js';
import { ensureTopics } from '../src/kafka/topics.js';
import type { IncomingMessage, KafkaClients } from '../src/kafka/types.js';
import { Metrics } from '../src/metrics.js';
import { connectHttp, makeServices, OPS_KEY, READER_KEY, resultJson, startHttp, tempDir } from './helpers.js';
import { kafkaSecurityEnv, runCleanups, waitFor } from './integration.js';

const BROKERS = process.env.KAFKA_BOOTSTRAP_SERVERS;

describe.skipIf(!BROKERS)('Kafka integration (real broker)', { timeout: 90_000 }, () => {
  const run = `it-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
  let settings: KafkaSettings;
  let clients: KafkaClients;
  let admin: Admin;
  let created: string[] = [];
  const cleanups: (() => Promise<unknown>)[] = [];

  beforeAll(async () => {
    settings = loadKafkaSettings({
      ...kafkaSecurityEnv(),
      KAFKA_ENABLED: 'true',
      KAFKA_BOOTSTRAP_SERVERS: BROKERS!,
      KAFKA_CLIENT_ID: `mcp-${run}`,
      KAFKA_CONNECTION_TIMEOUT_MS: '3000',
      KAFKA_TOPIC_TOOL_CALLS: `${run}.tool-calls`,
      KAFKA_TOPIC_ALERTS: `${run}.alerts`,
      KAFKA_TOPIC_TOOL_CALLS_DLQ: `${run}.tool-calls.dlq`,
      KAFKA_TOPIC_INCIDENT_COMMANDS: `${run}.incident-commands`,
      KAFKA_TOPIC_INCIDENT_EVENTS: `${run}.incident-events`,
      KAFKA_TOPIC_INCIDENT_COMMANDS_DLQ: `${run}.incident-commands.dlq`,
    });
    const { Kafka, logLevel } = await import('kafkajs');
    const kafka = new Kafka({ ...kafkaConfig(settings), clientId: `admin-${run}`, retry: { retries: 2 }, logLevel: logLevel.ERROR });
    admin = kafka.admin();
    await admin.connect();
    // The same code path as the cloud overlays' kafka-topics Job (node dist/src/kafka/cli.js create-topics).
    created = await ensureTopics(settings);
    clients = await createKafkajsClients(settings);
  }, 30_000);

  // Teardown: every consumer leaves its group, the producers, HTTP servers and MCP clients close, all
  // at the same time (one kafkajs consumer can take a few seconds to stop its fetch loop), each with
  // its own limit. Topics are deleted only after the clients are gone, then the admin disconnects.
  afterAll(async () => {
    const started = Date.now();
    await runCleanups(cleanups, 20_000);
    if (admin) {
      await admin.deleteTopics({ topics: Object.values(settings.topics), timeout: 10_000 }).catch(() => undefined);
      await admin.disconnect().catch(() => undefined);
    }
    if (process.env.KAFKA_TEST_TIMING) console.log(`kafka integration teardown took ${Date.now() - started} ms`);
  }, 60_000);

  /** Reads a topic from the beginning with a throwaway group and collects what arrives. */
  async function collect(topic: string): Promise<IncomingMessage[]> {
    const seen: IncomingMessage[] = [];
    const consumer = clients.consumer(`${run}-reader-${topic}`);
    await consumer.connect();
    await consumer.subscribe([topic], true);
    await consumer.run(async (m) => void seen.push(m));
    cleanups.push(() => consumer.disconnect());
    return seen;
  }

  it('create-topics makes the six topics with KAFKA_PARTITIONS partitions, and a second run makes none', async () => {
    expect(created.sort()).toEqual(Object.values(settings.topics).sort());
    const metadata = await admin.fetchTopicMetadata({ topics: Object.values(settings.topics) });
    expect(metadata.topics.map((t) => t.partitions.length)).toEqual([3, 3, 3, 3, 3, 3]);
    expect(await ensureTopics(settings)).toEqual([]);
  });

  it('publishes tool calls made over HTTP; the verifier checks the chain and alerts on a forged event', async () => {
    const services = makeServices({ settings: { kafka: settings }, kafkaClients: clients, kafkaStatusGroup: `${run}-status-a` });
    services.kafka!.start();
    const http = await startHttp(services);
    cleanups.push(() => http.close(), () => services.kafka!.close(5000));

    const ops = await connectHttp(http.url, OPS_KEY);
    const reader = await connectHttp(http.url, READER_KEY);
    await reader.callTool({ name: 'get_service_status', arguments: { service: 'billing-worker' } });
    await reader.callTool({ name: 'create_incident_ticket', arguments: { service: 'billing-worker' } }); // denied
    await ops.callTool({ name: 'search_runbooks', arguments: { query: 'latency rollback' } });
    await ops.callTool({ name: 'query_metrics', arguments: { service: 'route-planner', metric: 'latency_p95_ms' } });
    await ops.close();
    await reader.close();
    expect(await services.kafka!.publisher.flush(20_000)).toBe(true);
    expect(services.metrics.value('mcp_kafka_events_published_total', { topic: settings.topics.toolCalls })).toBe(4);

    const metrics = new Metrics();
    const verifier = new AuditChainVerifier({ denialThreshold: 5, denialWindowMs: 60_000 });
    const consumer = clients.consumer(`${run}-verifier`);
    const producer = new SharedProducer(clients.producer());
    cleanups.push(() => consumer.disconnect(), () => producer.disconnect());
    await new AuditVerifierService({ consumer, producer, topics: settings.topics, group: `${run}-verifier`, metrics, verifier }).start();

    await waitFor('4 verified events', () => metrics.value('mcp_verifier_events_total', { result: 'verified' }) === 4 || undefined);
    expect(verifier.usageFor('reader')).toEqual({ ok: 1, denied: 1 });
    expect(verifier.usageFor('ops')).toEqual({ ok: 2 });

    // Forge the next reader event: an edited copy of the last reader entry with its old hash.
    const lines = readFileSync(services.audit.path, 'utf8').trimEnd().split('\n').map((l) => JSON.parse(l) as AuditEntry);
    const last = lines.filter((e) => e.client_id === 'reader').at(-1)!;
    const forged = toolCalledEvent({ ...last, seq: lines.length + 1, outcome: 'ok' }, { clientSeq: 3, clientPrevHash: last.hash }, 'forged-request');
    await producer.send(settings.topics.toolCalls, [encodeMessage(toolCalledSchema, forged, 'reader')]);

    const alerts = await collect(settings.topics.alerts);
    const alert = await waitFor('an audit.alert', () => alerts[0]);
    expect(alert.key).toBe('reader');
    expect(decodeMessage(auditAlertSchema, alert)).toMatchObject({ kind: 'hash_mismatch', client_id: 'reader', client_seq: 3 });

    const events = await collect(settings.topics.toolCalls);
    await waitFor('5 records on the tool-calls topic', () => events.length === 5 || undefined);
    const readerPartitions = new Set(events.filter((m) => m.key === 'reader').map((m) => m.partition));
    expect(readerPartitions.size).toBe(1); // keyed by client id: one partition per client
  });

  it('creates a ticket asynchronously: command, worker, incident.created, get_ticket_request', async () => {
    const services = makeServices({ settings: { kafka: settings }, kafkaClients: clients, kafkaStatusGroup: `${run}-status-b` });
    services.kafka!.start();
    const http = await startHttp(services);
    cleanups.push(() => http.close(), () => services.kafka!.close(5000));

    const consumer = clients.consumer(`${run}-worker`);
    const producer = new SharedProducer(clients.producer());
    cleanups.push(() => consumer.disconnect(), () => producer.disconnect());
    const tracker = new FileTicketTracker(join(tempDir(), 'tickets.jsonl'));
    await new TicketWorker({
      consumer,
      producer,
      tracker,
      topics: settings.topics,
      group: `${run}-worker`,
      metrics: new Metrics(),
      maxAttempts: 3,
      backoffBaseMs: 100,
    }).start();

    const ops = await connectHttp(http.url, OPS_KEY);
    cleanups.push(() => ops.close());
    const queued = resultJson(
      (await ops.callTool({
        name: 'create_incident_ticket',
        arguments: { service: 'billing-worker', severity: 'sev3', title: 'Invoice queue backlog', reporter_email: 'oncall@tidewell.example', dry_run: false },
      })) as CallToolResult,
    );
    expect(queued).toMatchObject({ status: 'queued', dry_run: false });

    const status = await waitFor('the ticket to be created', async () => {
      const json = resultJson((await ops.callTool({ name: 'get_ticket_request', arguments: { request_id: queued.request_id } })) as CallToolResult);
      return json.status === 'created' ? json : undefined;
    });
    expect(status.ticket_id).toBe('INC-3001');
    expect(tracker.findByRequest(queued.request_id)?.id).toBe('INC-3001');
  });
});
