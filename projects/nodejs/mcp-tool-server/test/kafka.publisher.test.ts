// Tests for publishing tool.called events to Kafka: buffering, drops, schemas
// and health wiring.
//
// Author: Animesh Kumar Dubey

import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import type { AuditEntry } from '../src/audit.js';
import { BufferedPublisher, SharedProducer } from '../src/events/publisher.js';
import {
  decodeMessage,
  encodeMessage,
  jsonSchemaFile,
  PoisonMessageError,
  SCHEMA_FILES,
  SchemaError,
  toolCalledSchema,
} from '../src/events/schemas.js';
import { KafkaToolCallSink } from '../src/events/toolCalls.js';
import { InMemoryKafka } from '../src/kafka/memory.js';
import { Metrics } from '../src/metrics.js';
import { makeKafkaServices, makeServices, principalFor, resultJson } from './helpers.js';

const TOPIC = 'mcp.tool-calls';

async function calls(services: ReturnType<typeof makeServices>, list: [string, string, Record<string, unknown>][]) {
  const results = [];
  for (const [client, tool, args] of list) results.push(await services.gateway.call(principalFor(services, client), 'test', tool, args));
  return results;
}

const SOME_CALLS: [string, string, Record<string, unknown>][] = [
  ['reader', 'get_service_status', { service: 'billing-worker' }],
  ['ops', 'search_runbooks', { query: 'latency' }],
  ['reader', 'create_incident_ticket', { service: 'billing-worker' }], // denied
  ['reader', 'query_metrics', { service: 'route-planner', metric: 'cpu_pct' }],
  ['ops', 'get_service_status', { service: 'nope' }], // invalid
];

function auditLines(path: string): AuditEntry[] {
  return readFileSync(path, 'utf8').trimEnd().split('\n').map((l) => JSON.parse(l) as AuditEntry);
}

describe('tool.called events', () => {
  it('publishes every audit entry keyed by client id, with the chain fields and headers', async () => {
    const kafka = new InMemoryKafka(3);
    const services = makeKafkaServices(kafka);
    await calls(services, SOME_CALLS);
    expect(await services.kafka!.publisher.flush(1000)).toBe(true);

    const messages = kafka.messages(TOPIC);
    expect(messages).toHaveLength(5);
    const file = auditLines(services.audit.path);
    for (const m of messages) {
      const event = decodeMessage(toolCalledSchema, m);
      expect(m.key).toBe(event.entry.client_id);
      expect(m.partition).toBe(kafka.partitionFor(event.entry.client_id));
      expect(m.headers).toMatchObject({
        'schema-version': '1',
        'event-type': 'tool.called',
        'client-id': event.entry.client_id,
        'request-id': event.request_id,
        'content-type': 'application/json',
      });
      // The event carries the audit line unchanged, hash chain fields included.
      expect(event.entry).toEqual(file[event.entry.seq - 1]);
    }
    // Per client: one partition, client_seq 1..n in order, each linked to the previous hash.
    for (const client of ['reader', 'ops']) {
      const events = messages.map((m) => decodeMessage(toolCalledSchema, m)).filter((e) => e.entry.client_id === client);
      expect(events.map((e) => e.client_chain.client_seq)).toEqual(events.map((_, i) => i + 1));
      expect(events[0]!.client_chain.client_prev_hash).toBe('0'.repeat(64));
      for (let i = 1; i < events.length; i += 1) expect(events[i]!.client_chain.client_prev_hash).toBe(events[i - 1]!.entry.hash);
    }
    expect(services.metrics.value('mcp_kafka_events_published_total', { topic: TOPIC })).toBe(5);
  });

  it('continues each client chain across a restart from the audit file', async () => {
    const kafka = new InMemoryKafka(3);
    const first = makeKafkaServices(kafka);
    await calls(first, SOME_CALLS.slice(0, 2));
    await first.kafka!.publisher.flush(1000);
    const restarted = makeServices({
      settings: { auditFile: first.audit.path, kafka: first.settings.kafka },
      kafkaClients: kafka,
      kafkaStatusGroup: 'status-test-2',
    });
    await calls(restarted, [['reader', 'get_service_status', { service: 'route-planner' }]]);
    await restarted.kafka!.publisher.flush(1000);
    const readerEvents = kafka
      .messages(TOPIC)
      .map((m) => decodeMessage(toolCalledSchema, m))
      .filter((e) => e.entry.client_id === 'reader');
    expect(readerEvents.map((e) => e.client_chain.client_seq)).toEqual([1, 2]);
    expect(readerEvents[1]!.client_chain.client_prev_hash).toBe(readerEvents[0]!.entry.hash);
  });

  it('never fails a tool call while the broker is down, and delivers the buffer in order when it returns', async () => {
    const kafka = new InMemoryKafka(3);
    kafka.down = true;
    const services = makeKafkaServices(kafka);
    const results = await calls(services, SOME_CALLS.slice(0, 2));
    expect(results.map((r) => r.isError ?? false)).toEqual([false, false]);
    expect(services.audit.entries).toBe(2);
    expect(await services.kafka!.publisher.flush(100)).toBe(false);
    expect(kafka.messages(TOPIC)).toHaveLength(0);
    expect(services.kafka!.publisher.depth).toBe(2);
    expect(services.metrics.value('mcp_kafka_publish_errors_total', { topic: TOPIC, kind: 'error' })).toBeGreaterThan(0);
    expect(services.kafka!.health()).toMatchObject({ producer_connected: false, buffer_depth: 2 });

    kafka.down = false;
    expect(await services.kafka!.publisher.flush(3000)).toBe(true);
    expect(kafka.messages(TOPIC).map((m) => decodeMessage(toolCalledSchema, m).entry.seq).sort()).toEqual([1, 2]);
    expect(services.metrics.render()).toContain('mcp_kafka_producer_connected 1');
  });

  it('drops and counts events when the buffer is full instead of blocking calls', async () => {
    const kafka = new InMemoryKafka(3);
    const release = kafka.hold(); // the broker accepts the connection but never answers
    const services = makeKafkaServices(kafka, { KAFKA_BUFFER_MAX: '2' });
    const started = Date.now();
    const results = await calls(services, [...SOME_CALLS, ...SOME_CALLS].slice(0, 6));
    expect(Date.now() - started).toBeLessThan(1000);
    expect(results).toHaveLength(6);
    expect(services.audit.entries).toBe(6);
    expect(services.metrics.value('mcp_kafka_events_dropped_total', { reason: 'buffer_full' })).toBe(4);
    release();
    expect(await services.kafka!.publisher.flush(1000)).toBe(true);
    expect(kafka.messages(TOPIC)).toHaveLength(2);
  });

  it('counts a stalled send and keeps waiting for it rather than sending twice', async () => {
    const kafka = new InMemoryKafka(3);
    const release = kafka.hold();
    const services = makeKafkaServices(kafka, { KAFKA_SEND_TIMEOUT_MS: '30' });
    await calls(services, SOME_CALLS.slice(0, 1));
    await new Promise((r) => setTimeout(r, 80));
    expect(services.metrics.value('mcp_kafka_publish_errors_total', { topic: TOPIC, kind: 'stalled' })).toBe(1);
    release();
    expect(await services.kafka!.publisher.flush(1000)).toBe(true);
    expect(kafka.messages(TOPIC)).toHaveLength(1);
  });

  it('flushes on close and counts what could not be sent', async () => {
    const kafka = new InMemoryKafka(3);
    kafka.down = true;
    const services = makeKafkaServices(kafka);
    await calls(services, SOME_CALLS.slice(0, 3));
    await services.kafka!.close(50);
    expect(services.metrics.value('mcp_kafka_events_dropped_total', { reason: 'shutdown' })).toBe(3);
    // After close, new events are refused (counted), and calls still work.
    const late = await calls(services, SOME_CALLS.slice(0, 1));
    expect(late[0]!.isError ?? false).toBe(false);
    expect(services.metrics.value('mcp_kafka_events_dropped_total', { reason: 'shutdown' })).toBe(4);
  });

  it('drops an event that fails schema validation without throwing', () => {
    const metrics = new Metrics();
    const kafka = new InMemoryKafka();
    const publisher = new BufferedPublisher(new SharedProducer(kafka.producer()), metrics, { bufferMax: 10, batchSize: 10, sendTimeoutMs: 1000 });
    const sink = new KafkaToolCallSink(publisher, TOPIC, metrics);
    const bad = { seq: 1, ts: 'yesterday', client_id: 'ops' } as unknown as AuditEntry;
    expect(() => sink.toolCalled(bad, { clientSeq: 1, clientPrevHash: '0'.repeat(64) }, 'r1')).not.toThrow();
    expect(metrics.value('mcp_kafka_events_dropped_total', { reason: 'invalid' })).toBe(1);
    expect(publisher.depth).toBe(0);
  });
});

describe('message schemas', () => {
  it('keeps schemas/*.json in step with the zod schemas', () => {
    for (const [name, schema] of Object.entries(SCHEMA_FILES)) {
      expect(readFileSync(`schemas/${name}`, 'utf8'), `${name} is stale: run npm run schemas`).toBe(jsonSchemaFile(name, schema));
    }
  });

  it('validates on produce', () => {
    expect(() => encodeMessage(toolCalledSchema, { event_type: 'tool.called', schema_version: 1 }, 'ops')).toThrow(SchemaError);
  });

  it('classifies unusable messages on consume as poison', () => {
    const base = { topic: TOPIC, partition: 0, offset: '0', key: 'ops', headers: {} };
    const reason = (m: Partial<typeof base> & { value: string | null; headers?: Record<string, string> }) => {
      try {
        decodeMessage(toolCalledSchema, { ...base, ...m });
        return 'ok';
      } catch (err) {
        return err instanceof PoisonMessageError ? err.reason : 'other';
      }
    };
    expect(reason({ value: null })).toBe('empty_value');
    expect(reason({ value: '{nope' })).toBe('invalid_json');
    expect(reason({ value: '{}', headers: { 'schema-version': '2' } })).toBe('unsupported_schema_version');
    expect(reason({ value: '{"schema_version":3}' })).toBe('unsupported_schema_version');
    expect(reason({ value: '{"schema_version":1,"event_type":"tool.called"}' })).toBe('schema_validation');
  });
});

describe('Kafka mode wiring', () => {
  it('reports Kafka state on /health only in Kafka mode', async () => {
    const kafka = new InMemoryKafka();
    const services = makeKafkaServices(kafka);
    services.kafka!.start();
    await new Promise((r) => setTimeout(r, 10));
    expect(services.kafka!.health()).toMatchObject({
      enabled: true,
      producer_connected: true,
      buffer_depth: 0,
      status_consumer_running: true,
      ticket_requests: { queued: 0, created: 0, failed: 0, publish_failed: 0 },
    });
    expect(makeServices().kafka).toBeUndefined();
    const ok = await services.gateway.call(principalFor(services, 'ops'), 'test', 'get_service_status', { service: 'billing-worker' });
    expect(resultJson(ok).service).toBe('billing-worker');
    await services.kafka!.close(100);
  });
});
