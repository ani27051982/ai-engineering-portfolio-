// Tests for queued incident ticket requests over Kafka: worker, idempotency,
// retries and dead letters.
//
// Author: Animesh Kumar Dubey

import { appendFileSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { SharedProducer } from '../src/events/publisher.js';
import {
  decodeMessage,
  incidentEventSchema,
  incidentRequestedSchema,
  type IncidentEvent,
  type IncidentRequested,
} from '../src/events/schemas.js';
import { TicketRequestStore, type TicketRequestView } from '../src/events/incidents.js';
import { FileTicketTracker, StoreUnavailableError, TicketWorker, type TicketTracker } from '../src/events/ticketWorker.js';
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

  it('reports a request that failed and was sent again as created', async () => {
    const { kafka, call } = setup();
    const path = join(tempDir(), 'tickets.jsonl');
    const broken = await startWorker(kafka, new FileTicketTracker(path, new Set(['billing-worker'])));
    const { request_id } = resultJson(await call('ops', 'create_incident_ticket', { ...TICKET, dry_run: false }));
    await kafka.drainAll();
    expect(resultJson(await call('ops', 'get_ticket_request', { request_id }))).toMatchObject({ status: 'failed' });

    // The tracker is repaired and the dead letter goes back on the command topic.
    await kafka.consumers.at(-1)!.disconnect();
    expect(broken.metrics.value('mcp_ticket_worker_commands_total', { result: 'failed' })).toBe(1);
    await startWorker(kafka, new FileTicketTracker(path));
    const dead = kafka.messages(T.incidentCommandsDlq)[0]!;
    kafka.append(T.incidentCommands, { key: dead.key, value: dead.value, headers: dead.headers });
    await kafka.drainAll();
    expect(resultJson(await call('ops', 'get_ticket_request', { request_id }))).toMatchObject({ status: 'created', ticket_id: 'INC-3001', error: null });
  });

  it('keeps a command while the tracker database is down: no attempt used up, nothing dead-lettered', async () => {
    const { kafka, call } = setup();
    const file = tracker();
    let down = true;
    let tries = 0;
    const flaky: TicketTracker = {
      findByRequest: (id) => file.findByRequest(id),
      create: (cmd) => {
        tries += 1;
        if (down) throw new StoreUnavailableError('Postgres could not take the ticket');
        return file.create(cmd);
      },
    };
    const { metrics } = await startWorker(kafka, flaky);
    const { request_id } = resultJson(await call('ops', 'create_incident_ticket', { ...TICKET, dry_run: false }));
    await expect(kafka.drainAll()).rejects.toThrow('Postgres could not take the ticket');
    expect(tries).toBe(1);
    expect(kafka.messages(T.incidentCommandsDlq)).toEqual([]);
    down = false;
    await kafka.drainAll();
    expect(metrics.value('mcp_ticket_worker_commands_total', { result: 'created' })).toBe(1);
    expect(file.findByRequest(request_id)?.id).toBe('INC-3001');
  });

  it('starts after a crash in the middle of writing a ticket', () => {
    const t = tracker();
    const cmd = (request_id: string) => ({ ...TICKET, request_id, requested_by: 'ops' }) as unknown as IncidentRequested;
    t.create(cmd('req-1'));
    appendFileSync(t.path, '{"id":"INC-3002","request');
    const again = new FileTicketTracker(t.path);
    expect(again.size).toBe(1);
    expect(again.create(cmd('req-2')).id).toBe('INC-3002');
    expect(new FileTicketTracker(t.path).size).toBe(2);
  });

  it('refuses a title that the ticket table cannot hold', async () => {
    const { kafka, call } = setup();
    for (const title of ['Backlog\u0000 again', 'Backlog \ud800', '\u{1F600}\u{1F600}\u{1F600}']) {
      expect(resultJson(await call('ops', 'create_incident_ticket', { ...TICKET, title, dry_run: false })), title).toMatchObject({ error: 'invalid_arguments' });
    }
    expect(kafka.messages(T.incidentCommands)).toEqual([]);
  });

  it('retries by a caller while the audit log cannot be written queue at most one ticket', async () => {
    const { kafka, services, call } = setup();
    const t = tracker();
    await startWorker(kafka, t);
    services.audit.appendLinked = () => {
      throw new Error('disk full');
    };
    const answers = [];
    for (let i = 0; i < 3; i++) answers.push(resultJson(await call('ops', 'create_incident_ticket', { ...TICKET, dry_run: false })));
    await kafka.drainAll();
    expect(t.size).toBe(1);
    expect(t.findByRequest(answers[0]!.request_id)).toBeDefined(); // the caller can look it up
    expect(answers.map((a) => a.may_have_taken_effect)).toEqual([true, undefined, undefined]);
  });

  it('keeps a bounded number of requests in memory and finds older ones in the ticket store', async () => {
    const cmd = (i: number) => ({ ...TICKET, request_id: `req-${i}`, requested_by: 'ops', requested_at: '2026-12-01T12:00:00Z' }) as unknown as IncidentRequested;
    const store = new TicketRequestStore(() => new Date(), 2);
    for (const i of [1, 2, 3]) store.recordQueued(cmd(i));
    expect(store.size).toBe(2);
    expect(store.get('req-1')).toBeUndefined();

    // A restarted server reads all commands, then all outcomes: what is still queued is known nowhere else.
    const rebuilt = new TicketRequestStore(() => new Date(), 5);
    for (let i = 1; i <= 10; i++) rebuilt.recordQueued(cmd(i));
    for (let i = 1; i <= 9; i++) rebuilt.applyEvent({ ...cmd(i), event_type: 'incident.created', ticket_id: `INC-${i}`, created_by: 'ops', created_at: 'then' } as unknown as IncidentEvent);
    expect(rebuilt.get('req-10')?.status).toBe('queued');
    expect(rebuilt.get('req-9')).toMatchObject({ status: 'created', ticket_id: 'INC-9' });
    expect(rebuilt.size).toBe(5);
    expect(rebuilt.countByStatus()).toEqual({ publish_failed: 0, queued: 1, created: 4, failed: 0 });

    const id = 'req-00000000-0000-4000-8000-000000000001';
    const stored: TicketRequestView = { request_id: id, status: 'created', service: 'billing-worker', severity: 'sev3', title: 'Old one', requested_by: 'ops', requested_at: 'then', ticket_id: 'INC-3001', error: null, updated_at: 'then' };
    const services = makeKafkaServices(new InMemoryKafka(1), {}, {
      tickets: { backend: 'postgres', create: () => Promise.reject(new Error('unused')), findRequest: async (q) => (q === id ? stored : undefined) },
      clients: testClients({ reader: { scopes: ['incidents:read'] } }),
    });
    const get = async (client: string) => resultJson(await services.gateway.call(principalFor(services, client), 'test', 'get_ticket_request', { request_id: id }));
    expect(await get('ops')).toMatchObject({ status: 'created', ticket_id: 'INC-3001' });
    expect(await get('reader')).toMatchObject({ error: 'not_found' }); // somebody else's request
  });
});
