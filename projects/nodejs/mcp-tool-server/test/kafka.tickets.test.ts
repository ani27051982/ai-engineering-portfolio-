// Tests for queued incident ticket requests over Kafka: worker, idempotency,
// retries and dead letters.
//
// Author: Animesh Kumar Dubey

import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { SharedProducer } from '../src/events/publisher.js';
import {
  decodeMessage,
  incidentEventSchema,
  incidentRequestedSchema,
  type IncidentRequested,
} from '../src/events/schemas.js';
import { FileTicketTracker, TicketWorker, type TicketTracker } from '../src/events/ticketWorker.js';
import { DEFAULT_TOPICS } from '../src/kafka/config.js';
import { InMemoryKafka } from '../src/kafka/memory.js';
import { Metrics } from '../src/metrics.js';
import { connectInMemory, makeKafkaServices, principalFor, resultJson, tempDir, testClients } from './helpers.js';

const T = DEFAULT_TOPICS;
const TICKET = {
  service: 'billing-worker',
  severity: 'sev3',
  title: 'Invoice queue backlog',
  description: 'Queue depth above 10k',
  reporter_email: 'oncall@tidewell.example',
};

function setup(env: Record<string, string> = {}) {
  const kafka = new InMemoryKafka(3);
  const services = makeKafkaServices(kafka, env, {
    clients: testClients({ reader: { scopes: ['runbooks:read', 'status:read', 'metrics:read', 'incidents:read'] } }),
  });
  services.kafka!.start();
  const call = async (client: string, tool: string, args: Record<string, unknown>) =>
    services.gateway.call(principalFor(services, client), 'test', tool, args);
  return { kafka, services, call };
}

async function startWorker(kafka: InMemoryKafka, tracker: TicketTracker, opts: { maxAttempts?: number; delays?: number[] } = {}) {
  const metrics = new Metrics();
  const worker = new TicketWorker({
    consumer: kafka.consumer('mcp-ticket-worker'),
    producer: new SharedProducer(kafka.producer()),
    tracker,
    topics: T,
    group: 'mcp-ticket-worker',
    metrics,
    maxAttempts: opts.maxAttempts ?? 3,
    backoffBaseMs: 100,
    sleep: async (ms) => void opts.delays?.push(ms),
  });
  await worker.start();
  return { worker, metrics };
}

const tracker = () => new FileTicketTracker(join(tempDir(), 'tickets.jsonl'));
const outcome = (m: { value: string | null }) => JSON.parse(m.value!) as Record<string, unknown>;

describe('asynchronous ticket requests over Kafka', () => {
  it('adds get_ticket_request to the tool list in Kafka mode only', async () => {
    const { services } = setup();
    const ops = await connectInMemory(services, 'ops');
    expect((await ops.listTools()).tools.map((t) => t.name)).toEqual([
      'search_runbooks',
      'get_service_status',
      'query_metrics',
      'create_incident_ticket',
      'get_ticket_request',
      'summarize_incident',
    ]);
  });

  it('publishes nothing for a dry run', async () => {
    const { kafka, call } = setup();
    const json = resultJson(await call('ops', 'create_incident_ticket', TICKET));
    expect(json).toMatchObject({ dry_run: true, ticket_id: null, status: 'dry_run', request_id: null });
    expect(kafka.messages(T.incidentCommands)).toEqual([]);
  });

  it('queues incident.requested keyed by service and returns a request id', async () => {
    const { kafka, services, call } = setup();
    const json = resultJson(await call('ops', 'create_incident_ticket', { ...TICKET, dry_run: false }));
    expect(json).toMatchObject({ dry_run: false, ticket_id: null, status: 'queued' });
    expect(json.request_id).toMatch(/^req-[0-9a-f-]{36}$/);

    const [message, ...rest] = kafka.messages(T.incidentCommands);
    expect(rest).toEqual([]);
    expect(message!.key).toBe('billing-worker');
    expect(message!.headers).toMatchObject({ 'event-type': 'incident.requested', 'schema-version': '1', 'client-id': 'ops', 'request-id': json.request_id });
    const cmd = decodeMessage(incidentRequestedSchema, message!);
    expect(cmd).toMatchObject({ request_id: json.request_id, requested_by: 'ops', service: 'billing-worker', title: 'Invoice queue backlog' });
    expect(message!.value).not.toContain('oncall@'); // the reporter email never goes on the topic
    expect(readFileSync(services.audit.path, 'utf8')).toContain('"reporter_email":"[REDACTED]"');

    const status = resultJson(await call('ops', 'get_ticket_request', { request_id: json.request_id }));
    expect(status).toMatchObject({ status: 'queued', ticket_id: null, service: 'billing-worker' });
  });

  it('runs the ticket worker end to end: ticket created, incident.created published, status updated', async () => {
    const { kafka, call } = setup();
    const t = tracker();
    const { metrics } = await startWorker(kafka, t);
    const { request_id } = resultJson(await call('ops', 'create_incident_ticket', { ...TICKET, dry_run: false }));
    await kafka.drainAll();

    expect(t.findByRequest(request_id)).toMatchObject({ id: 'INC-3001', service: 'billing-worker', created_by: 'ops' });
    const events = kafka.messages(T.incidentEvents);
    expect(events).toHaveLength(1);
    expect(events[0]!.key).toBe('billing-worker');
    expect(decodeMessage(incidentEventSchema, events[0]!)).toMatchObject({ event_type: 'incident.created', request_id, ticket_id: 'INC-3001', attempts: 1 });
    expect(resultJson(await call('ops', 'get_ticket_request', { request_id }))).toMatchObject({ status: 'created', ticket_id: 'INC-3001', error: null });
    expect(metrics.value('mcp_ticket_worker_commands_total', { result: 'created' })).toBe(1);
    expect(kafka.committedOffset('mcp-ticket-worker', T.incidentCommands, kafka.partitionFor('billing-worker'))).toBe('1');
  });

  it('is idempotent: a redelivered command creates no second ticket and republishes the same outcome', async () => {
    const { kafka, call } = setup();
    const t = tracker();
    const { metrics } = await startWorker(kafka, t);
    await call('ops', 'create_incident_ticket', { ...TICKET, dry_run: false });
    const original = kafka.messages(T.incidentCommands)[0]!;
    kafka.append(T.incidentCommands, { key: original.key, value: original.value, headers: original.headers });
    await kafka.drainAll();
    expect(t.size).toBe(1);
    const created = kafka.messages(T.incidentEvents).map(outcome);
    expect(created.map((e) => e.ticket_id)).toEqual(['INC-3001', 'INC-3001']);
    expect(metrics.value('mcp_ticket_worker_commands_total', { result: 'duplicate' })).toBe(1);
  });

  it('keeps the request-id index in the tracker file across a worker restart', () => {
    const path = join(tempDir(), 'tickets.jsonl');
    const cmd = { request_id: 'req-1', service: 'billing-worker', severity: 'sev3', title: 'Disk full', description: '', requested_by: 'ops' } as IncidentRequested;
    new FileTicketTracker(path).create(cmd);
    const reopened = new FileTicketTracker(path);
    expect(reopened.findByRequest('req-1')?.id).toBe('INC-3001');
    expect(reopened.create({ ...cmd, request_id: 'req-2' }).id).toBe('INC-3002');
  });

  it('retries a failing tracker with exponential backoff', async () => {
    const { kafka, call } = setup();
    const inner = tracker();
    let failures = 2;
    const flaky: TicketTracker = {
      findByRequest: (id) => inner.findByRequest(id),
      create: (cmd) => {
        if (failures-- > 0) throw new Error('tracker timeout');
        return inner.create(cmd);
      },
    };
    const delays: number[] = [];
    await startWorker(kafka, flaky, { maxAttempts: 4, delays });
    const { request_id } = resultJson(await call('ops', 'create_incident_ticket', { ...TICKET, dry_run: false }));
    await kafka.drainAll();
    expect(delays).toEqual([100, 200]);
    expect(outcome(kafka.messages(T.incidentEvents)[0]!)).toMatchObject({ event_type: 'incident.created', request_id, attempts: 3 });
  });

  it('dead-letters a command after the last attempt and reports incident.failed', async () => {
    const { kafka, call } = setup();
    const failing = new FileTicketTracker(join(tempDir(), 'tickets.jsonl'), new Set(['billing-worker']));
    const delays: number[] = [];
    const { metrics } = await startWorker(kafka, failing, { maxAttempts: 3, delays });
    const { request_id } = resultJson(await call('ops', 'create_incident_ticket', { ...TICKET, dry_run: false }));
    await kafka.drainAll();

    expect(delays).toEqual([100, 200]);
    const [dlq] = kafka.messages(T.incidentCommandsDlq);
    expect(dlq!.value).toBe(kafka.messages(T.incidentCommands)[0]!.value);
    expect(dlq!.headers).toMatchObject({
      'request-id': request_id,
      'dlq-original-topic': T.incidentCommands,
      'dlq-original-offset': '0',
      'dlq-consumer-group': 'mcp-ticket-worker',
      'dlq-reason': 'processing_failed',
      'dlq-attempts': '3',
      'dlq-error': 'tracker rejected the ticket for billing-worker (fault injection)',
    });
    expect(outcome(kafka.messages(T.incidentEvents)[0]!)).toMatchObject({ event_type: 'incident.failed', request_id, attempts: 3 });
    expect(resultJson(await call('ops', 'get_ticket_request', { request_id }))).toMatchObject({ status: 'failed', ticket_id: null });
    expect(metrics.value('mcp_ticket_worker_commands_total', { result: 'failed' })).toBe(1);
    expect(kafka.committedOffset('mcp-ticket-worker', T.incidentCommands, kafka.partitionFor('billing-worker'))).toBe('1');
  });

  it('dead-letters a poison command at once and keeps processing the partition', async () => {
    const { kafka, call } = setup();
    const t = tracker();
    const { metrics } = await startWorker(kafka, t);
    kafka.append(T.incidentCommands, { key: 'billing-worker', value: '{"schema_version":1,"event_type":"incident.requested"}', headers: {} });
    await call('ops', 'create_incident_ticket', { ...TICKET, dry_run: false });
    await kafka.drainAll();
    expect(kafka.messages(T.incidentCommandsDlq).map((m) => m.headers['dlq-reason'])).toEqual(['schema_validation']);
    expect(t.size).toBe(1);
    expect(metrics.value('mcp_ticket_worker_commands_total', { result: 'dead_lettered' })).toBe(1);
  });

  it('answers queue_unavailable when the broker does not take the command, and records it', async () => {
    const { kafka, services, call } = setup({ KAFKA_COMMAND_TIMEOUT_MS: '50' });
    kafka.down = true;
    const failed = await call('ops', 'create_incident_ticket', { ...TICKET, dry_run: false });
    expect(failed.isError).toBe(true);
    const err = resultJson(failed);
    expect(err.error).toBe('queue_unavailable');
    const requestId = /req-[0-9a-f-]{36}/.exec(err.message)![0];
    expect(resultJson(await call('ops', 'get_ticket_request', { request_id: requestId }))).toMatchObject({ status: 'publish_failed' });
    expect(services.metrics.value('mcp_tool_calls_total', { client: 'ops', tool: 'create_incident_ticket', outcome: 'error' })).toBe(1);

    // A broker that hangs is cut off by the command timeout instead of holding the call.
    kafka.down = false;
    const release = kafka.hold();
    const started = Date.now();
    const slow = await call('ops', 'create_incident_ticket', { ...TICKET, dry_run: false });
    expect(Date.now() - started).toBeLessThan(1000);
    expect(resultJson(slow).error).toBe('queue_unavailable');
    release();
  });

  it('shows a request only to the client that made it', async () => {
    const { call } = setup();
    const { request_id } = resultJson(await call('ops', 'create_incident_ticket', { ...TICKET, dry_run: false }));
    const other = await call('reader', 'get_ticket_request', { request_id });
    expect(resultJson(other)).toMatchObject({ error: 'not_found' });
    const unknown = await call('ops', 'get_ticket_request', { request_id: 'req-00000000-0000-4000-8000-000000000000' });
    expect(resultJson(unknown).error).toBe('not_found');
  });

  it('rebuilds request status from the topics in a restarted server', async () => {
    const { kafka, call } = setup();
    await startWorker(kafka, tracker());
    const { request_id } = resultJson(await call('ops', 'create_incident_ticket', { ...TICKET, dry_run: false }));
    await kafka.drainAll();
    // A restarted server has a new status group, which reads both topics from the beginning.
    const fresh = makeKafkaServices(kafka, {}, { kafkaStatusGroup: 'status-test-restarted' });
    fresh.kafka!.start();
    await new Promise((r) => setTimeout(r, 10));
    await kafka.drainAll();
    const json = resultJson(await fresh.gateway.call(principalFor(fresh, 'ops'), 'test', 'get_ticket_request', { request_id }));
    expect(json).toMatchObject({ status: 'created', ticket_id: 'INC-3001' });
  });
});
