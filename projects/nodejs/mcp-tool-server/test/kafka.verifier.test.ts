// Tests for the Kafka audit verifier: chain checks, alerts, dead letters,
// duplicates and restarts.
//
// Author: Animesh Kumar Dubey

import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { entryHash } from '../src/audit.js';
import { SharedProducer } from '../src/events/publisher.js';
import { auditAlertSchema, decodeMessage, type AuditAlertEvent } from '../src/events/schemas.js';
import { AuditChainVerifier, AuditVerifierService, type StateChange, type VerifierSnapshot, type VerifierStateStore, withChange } from '../src/events/verifier.js';
import { DEFAULT_TOPICS } from '../src/kafka/config.js';
import { InMemoryKafka } from '../src/kafka/memory.js';
import { Metrics } from '../src/metrics.js';
import { makeKafkaServices, principalFor, tempDir } from './helpers.js';

const T = DEFAULT_TOPICS;
const GROUP = 'mcp-audit-verifier';

async function produceCalls(kafka: InMemoryKafka, list: [string, string, Record<string, unknown>][]) {
  const services = makeKafkaServices(kafka);
  for (const [client, tool, args] of list) await services.gateway.call(principalFor(services, client), 'test', tool, args);
  await services.kafka!.publisher.flush(1000);
  return services;
}

async function startVerifier(kafka: InMemoryKafka, opts: { group?: string; threshold?: number; stateFile?: string; stateStore?: VerifierStateStore; clock?: () => Date } = {}) {
  const metrics = new Metrics();
  const verifier = new AuditChainVerifier({ denialThreshold: opts.threshold ?? 5, denialWindowMs: 60_000 });
  const service = new AuditVerifierService({
    consumer: kafka.consumer(opts.group ?? GROUP),
    producer: new SharedProducer(kafka.producer()),
    topics: T,
    group: opts.group ?? GROUP,
    metrics,
    verifier,
    retry: { attempts: 2, baseMs: 1, sleep: async () => undefined },
    ...(opts.stateFile ? { stateFile: opts.stateFile } : {}),
    ...(opts.stateStore ? { stateStore: opts.stateStore } : {}),
    ...(opts.clock ? { clock: opts.clock } : {}),
  });
  await service.start();
  return { metrics, verifier, service };
}

const alerts = (kafka: InMemoryKafka): AuditAlertEvent[] => kafka.messages(T.alerts).map((m) => decodeMessage(auditAlertSchema, m));
const result = (metrics: Metrics, r: string) => metrics.value('mcp_verifier_events_total', { result: r });

const MIXED: [string, string, Record<string, unknown>][] = [
  ['reader', 'get_service_status', { service: 'billing-worker' }],
  ['ops', 'search_runbooks', { query: 'latency' }],
  ['reader', 'create_incident_ticket', { service: 'billing-worker' }],
  ['ops', 'query_metrics', { service: 'route-planner', metric: 'cpu_pct' }],
  ['reader', 'query_metrics', { service: 'route-planner', metric: 'nope' }],
  ['ops', 'get_service_status', { service: 'route-planner' }],
];

describe('audit verifier', () => {
  it('verifies each client chain from the topic, counts usage and commits every offset', async () => {
    const kafka = new InMemoryKafka(3);
    await produceCalls(kafka, MIXED);
    const { metrics, verifier } = await startVerifier(kafka);
    await kafka.drainAll();
    expect(result(metrics, 'verified')).toBe(6);
    expect(alerts(kafka)).toEqual([]);
    expect(verifier.usageFor('reader')).toEqual({ ok: 1, denied: 1, invalid: 1 });
    expect(verifier.usageFor('ops')).toEqual({ ok: 3 });
    expect(metrics.value('mcp_verifier_client_calls_total', { client: 'reader', outcome: 'denied' })).toBe(1);
    for (const client of ['reader', 'ops']) {
      const p = kafka.partitionFor(client);
      expect(kafka.committedOffset(GROUP, T.toolCalls, p)).toBe(String(kafka.log(T.toolCalls)[p]!.length));
    }
    expect(metrics.render()).toMatch(/mcp_kafka_consumer_lag\{group="mcp-audit-verifier",partition="\d",topic="mcp.tool-calls"\} 0/);
  });

  it('raises hash_mismatch, keyed by client, when an event was edited on the topic', async () => {
    const kafka = new InMemoryKafka(3);
    await produceCalls(kafka, MIXED);
    const denied = kafka.messages(T.toolCalls).find((m) => m.value!.includes('"outcome":"denied"'))!;
    kafka.overwrite(T.toolCalls, denied.partition, Number(denied.offset), denied.value!.replace('"outcome":"denied"', '"outcome":"ok"'));
    const { metrics } = await startVerifier(kafka);
    await kafka.drainAll();
    const raised = alerts(kafka);
    expect(raised).toHaveLength(1);
    expect(raised[0]).toMatchObject({ kind: 'hash_mismatch', severity: 'critical', client_id: 'reader', client_seq: 2, alert_id: 'hash_mismatch:reader:2' });
    expect(kafka.messages(T.alerts)[0]!.key).toBe('reader');
    expect(metrics.value('mcp_verifier_alerts_total', { kind: 'hash_mismatch' })).toBe(1);
  });

  it('raises chain_broken when an edited event also has a recomputed hash', async () => {
    const kafka = new InMemoryKafka(3);
    await produceCalls(kafka, MIXED);
    const denied = kafka.messages(T.toolCalls).find((m) => m.value!.includes('"outcome":"denied"'))!;
    const event = JSON.parse(denied.value!);
    event.entry.outcome = 'ok';
    const { hash: _old, ...rest } = event.entry;
    event.entry.hash = entryHash(rest); // the forger recomputes this entry's hash ...
    kafka.overwrite(T.toolCalls, denied.partition, Number(denied.offset), JSON.stringify(event));
    await startVerifier(kafka);
    await kafka.drainAll();
    // ... but the next reader event still points at the original hash.
    expect(alerts(kafka).map((a) => [a.kind, a.client_seq])).toEqual([['chain_broken', 3]]);
  });

  it('raises chain_gap when events are missing, for example dropped by a full producer buffer', async () => {
    const kafka = new InMemoryKafka(3);
    const release = kafka.hold();
    const services = makeKafkaServices(kafka, { KAFKA_BUFFER_MAX: '1' });
    const reader = principalFor(services, 'reader');
    await services.gateway.call(reader, 'test', 'get_service_status', { service: 'billing-worker' });
    await services.gateway.call(reader, 'test', 'get_service_status', { service: 'route-planner' }); // dropped
    release();
    await services.kafka!.publisher.flush(1000);
    await services.gateway.call(reader, 'test', 'get_service_status', { service: 'billing-worker' });
    await services.kafka!.publisher.flush(1000);
    let now = Date.parse('2026-12-01T12:00:00Z');
    const { service } = await startVerifier(kafka, { clock: () => new Date(now) });
    await kafka.drainAll();
    now += 29_000;
    await service.releaseOverdue();
    expect(alerts(kafka)).toEqual([]); // it may still come: another replica publishes from its own buffer
    now += 1_000;
    await service.releaseOverdue();
    expect(alerts(kafka)).toMatchObject([{ kind: 'chain_gap', severity: 'warning', client_seq: 3, detail: '1 event(s) missing between client_seq 1 and 3' }]);
  });

  it('raises one repeated_denials alert for a burst of denied or rate-limited calls from one client', async () => {
    const kafka = new InMemoryKafka(3);
    const denied: [string, string, Record<string, unknown>] = ['reader', 'create_incident_ticket', {}];
    await produceCalls(kafka, [denied, denied, denied, ['ops', 'search_runbooks', { query: 'disk' }], denied, denied, denied]);
    await startVerifier(kafka, { threshold: 5 });
    await kafka.drainAll();
    expect(alerts(kafka)).toMatchObject([{ kind: 'repeated_denials', client_id: 'reader', client_seq: 5, severity: 'warning' }]);
  });

  it('dead-letters an unparseable message with its origin and carries on', async () => {
    const kafka = new InMemoryKafka(3);
    const poison = kafka.append(T.toolCalls, { key: 'reader', value: 'not json at all', headers: { 'request-id': 'abc' } });
    await produceCalls(kafka, MIXED.slice(0, 2));
    const { metrics } = await startVerifier(kafka);
    await kafka.drainAll();
    const dlq = kafka.messages(T.toolCallsDlq);
    expect(dlq).toHaveLength(1);
    expect(dlq[0]).toMatchObject({
      key: 'reader',
      value: 'not json at all',
      headers: {
        'request-id': 'abc',
        'dlq-original-topic': T.toolCalls,
        'dlq-original-partition': String(poison.partition),
        'dlq-original-offset': poison.offset,
        'dlq-consumer-group': GROUP,
        'dlq-reason': 'invalid_json',
        'dlq-attempts': '1',
      },
    });
    expect(result(metrics, 'dead_lettered')).toBe(1);
    expect(result(metrics, 'verified')).toBe(2);
    expect(kafka.committedOffset(GROUP, T.toolCalls, poison.partition)).toBe(String(kafka.log(T.toolCalls)[poison.partition]!.length));
  });

  it('does not commit when an alert cannot be published, and alerts once after redelivery', async () => {
    const kafka = new InMemoryKafka(3);
    await produceCalls(kafka, MIXED);
    const first = kafka.messages(T.toolCalls).find((m) => m.key === 'reader')!;
    kafka.overwrite(T.toolCalls, first.partition, 0, first.value!.replace('"outcome":"ok"', '"outcome":"error"'));
    const { metrics, verifier } = await startVerifier(kafka);
    const consumer = kafka.consumers.at(-1)!;
    kafka.down = true; // alerts cannot be written
    await expect(consumer.drain()).rejects.toThrow(/could not publish 1 alert/);
    expect(kafka.committedOffset(GROUP, T.toolCalls, first.partition)).toBeUndefined();
    expect(verifier.usageFor('reader')).toEqual({});
    kafka.down = false;
    await kafka.drainAll();
    expect(alerts(kafka).map((a) => a.alert_id)).toEqual(['hash_mismatch:reader:1']);
    expect(verifier.usageFor('reader')).toEqual({ error: 1, denied: 1, invalid: 1 });
    expect(result(metrics, 'duplicate')).toBe(0);
  });

  it('skips a redelivered event as a duplicate without counting it twice', async () => {
    const kafka = new InMemoryKafka(3);
    await produceCalls(kafka, MIXED.slice(0, 2));
    const again = kafka.messages(T.toolCalls)[0]!;
    kafka.append(T.toolCalls, { key: again.key, value: again.value, headers: again.headers }, again.partition);
    const { metrics, verifier } = await startVerifier(kafka);
    await kafka.drainAll();
    expect(result(metrics, 'duplicate')).toBe(1);
    expect(result(metrics, 'verified')).toBe(2);
    expect(alerts(kafka)).toEqual([]);
    expect(Object.values(verifier.usageFor(again.key!)).reduce((a, b) => a + b, 0)).toBe(1);
  });

  it('resumes from its state file and committed offsets after a restart', async () => {
    const kafka = new InMemoryKafka(3);
    const stateFile = join(tempDir(), 'verifier-state.json');
    const services = await produceCalls(kafka, MIXED.slice(0, 3));
    const one = await startVerifier(kafka, { stateFile });
    await kafka.drainAll();
    expect(result(one.metrics, 'verified')).toBe(3);
    await kafka.consumers.at(-1)!.disconnect();

    await services.gateway.call(principalFor(services, 'reader'), 'test', 'get_service_status', { service: 'route-planner' });
    await services.kafka!.publisher.flush(1000);
    const two = await startVerifier(kafka, { stateFile });
    await kafka.drainAll();
    // Only the new event is read, and it is checked against the restored chain head.
    expect(result(two.metrics, 'verified')).toBe(1);
    expect(result(two.metrics, 'anchored')).toBe(0);
    expect(two.verifier.usageFor('reader')).toEqual({ ok: 2, denied: 1 });
    expect(alerts(kafka)).toEqual([]);
  });

  it('anchors on the first event it sees for a client when it starts mid-stream', async () => {
    const kafka = new InMemoryKafka(3);
    const services = await produceCalls(kafka, MIXED.slice(0, 2));
    // A verifier with no state that only sees events from client_seq 2 onwards.
    for (const m of kafka.messages(T.toolCalls)) kafka.commit('late', m.topic, m.partition, String(kafka.log(T.toolCalls)[m.partition]!.length));
    await services.gateway.call(principalFor(services, 'reader'), 'test', 'get_service_status', { service: 'route-planner' });
    await services.gateway.call(principalFor(services, 'reader'), 'test', 'get_service_status', { service: 'billing-worker' });
    await services.kafka!.publisher.flush(1000);
    const { metrics } = await startVerifier(kafka, { group: 'late' });
    await kafka.drainAll();
    expect(result(metrics, 'anchored')).toBe(1);
    expect(result(metrics, 'verified')).toBe(1);
    expect(alerts(kafka)).toEqual([]);
  });

  /** Reader events 1 to n as the server would publish them, to be put on the topic in any order. */
  async function readerEvents(n: number) {
    const scratch = new InMemoryKafka(3);
    await produceCalls(scratch, Array.from({ length: n }, () => ['reader', 'get_service_status', { service: 'billing-worker' }]));
    const events = scratch.messages(T.toolCalls);
    const kafka = new InMemoryKafka(3);
    const put = (...positions: number[]) => {
      for (const i of positions) kafka.append(T.toolCalls, { key: 'reader', value: events[i - 1]!.value, headers: {} });
    };
    const partition = kafka.partitionFor('reader');
    return { kafka, events, put, committed: () => kafka.committedOffset(GROUP, T.toolCalls, partition) };
  }

  it('waits for events that two replicas published out of order, and commits past them only then', async () => {
    const { kafka, put, committed } = await readerEvents(5);
    const { verifier, metrics } = await startVerifier(kafka);
    put(1, 3, 5, 4);
    await kafka.drainAll();
    expect(committed()).toBe('1'); // the offset of event 3, the oldest one held
    expect(metrics.render()).toContain('mcp_verifier_events_held 3');
    expect(verifier.usageFor('reader')).toEqual({ ok: 1 });
    put(2);
    await kafka.drainAll();
    expect(alerts(kafka)).toEqual([]);
    expect(verifier.usageFor('reader')).toEqual({ ok: 5 });
    expect(result(metrics, 'verified')).toBe(5);
    expect(committed()).toBe('5');
  });

  it('reads held events again after a crash, and counts nothing twice', async () => {
    const { kafka, put } = await readerEvents(4);
    const stateFile = join(tempDir(), 'verifier-state.json');
    await startVerifier(kafka, { stateFile });
    put(1, 3, 4);
    await kafka.drainAll();
    await kafka.consumers.at(-1)!.disconnect(); // events 3 and 4 were only in memory
    const two = await startVerifier(kafka, { stateFile });
    put(2);
    await kafka.drainAll();
    expect(alerts(kafka)).toEqual([]);
    expect(two.verifier.usageFor('reader')).toEqual({ ok: 4 });
  });

  it('counts an event that comes after its gap was reported, once, and finds a forged one in its place', async () => {
    const { kafka, events, put } = await readerEvents(6);
    let now = 0;
    const { verifier, metrics, service } = await startVerifier(kafka, { clock: () => new Date(now) });
    put(1, 5);
    await kafka.drainAll();
    now = 30_000;
    await service.releaseOverdue();
    expect(alerts(kafka).map((a) => [a.kind, a.detail])).toEqual([['chain_gap', '3 event(s) missing between client_seq 1 and 5']]);

    put(3, 3, 6);
    await kafka.drainAll();
    expect(result(metrics, 'late')).toBe(1);
    expect(result(metrics, 'duplicate')).toBe(1);
    expect(verifier.usageFor('reader')).toEqual({ ok: 4 });

    // Event 4 is known by the link in event 5, event 2 by the link in event 3.
    for (const i of [4, 2]) {
      const forged = JSON.parse(events[i - 1]!.value!);
      const { hash: _old, ...rest } = { ...forged.entry, outcome: 'denied' };
      forged.entry = { ...rest, hash: entryHash(rest) };
      kafka.append(T.toolCalls, { key: 'reader', value: JSON.stringify(forged), headers: {} });
    }
    await kafka.drainAll();
    expect(alerts(kafka).slice(1).map((a) => a.alert_id)).toEqual(['chain_broken:reader:4', 'chain_broken:reader:2']);
    put(4, 2);
    await kafka.drainAll();
    expect(verifier.usageFor('reader')).toEqual({ ok: 6 });
    expect(alerts(kafka)).toHaveLength(3);
  });

  it('raises chain_broken for a different entry at a position already seen, and hash_mismatch for an edited old one', async () => {
    const { kafka, events, put } = await readerEvents(3);
    await startVerifier(kafka);
    put(1, 2, 3);
    const inserted = JSON.parse(events[0]!.value!);
    const { hash: _old, ...rest } = { ...inserted.entry, tool: 'something_else' };
    kafka.append(T.toolCalls, { key: 'reader', value: JSON.stringify({ ...inserted, entry: { ...rest, hash: entryHash(rest) } }), headers: {} });
    kafka.append(T.toolCalls, { key: 'reader', value: JSON.stringify({ ...inserted, entry: { ...rest, hash: 'a'.repeat(64) } }), headers: {} });
    await kafka.drainAll();
    expect(alerts(kafka).map((a) => [a.alert_id, a.detail])).toEqual([
      ['chain_broken:reader:1', 'two different entries claim client_seq 1'],
      ['hash_mismatch:reader:1', 'entry seq 1: hash does not match the entry contents'],
    ]);
  });

  it('takes over a client that another verifier of the group moved on', async () => {
    const { kafka, put, committed } = await readerEvents(5);
    // One durable state for the group, as with Postgres.
    let stored: VerifierSnapshot | undefined;
    const stateStore: VerifierStateStore = {
      load: async () => structuredClone(stored),
      loadClient: async (client) => stored?.clients[client] && { state: stored.clients[client], usage: stored.usage[client] ?? {} },
      record: async (change: StateChange) => void (stored = withChange(stored ?? { clients: {}, usage: {} }, change)),
    };
    const first = await startVerifier(kafka, { stateStore });
    const firstConsumer = kafka.consumers.at(-1)!;
    put(1, 2);
    await firstConsumer.drain();
    const second = await startVerifier(kafka, { stateStore }); // a rolling deploy: it loads its heads now ...
    put(3, 4);
    await firstConsumer.drain();
    await firstConsumer.disconnect();
    put(5);
    await kafka.consumers.at(-1)!.subscribe([T.toolCalls], true); // ... and gets the partition later
    await kafka.drainAll();
    expect(first.verifier.usageFor('reader')).toEqual({ ok: 4 });
    expect(second.verifier.usageFor('reader')).toEqual({ ok: 5 });
    expect(alerts(kafka)).toEqual([]);
    expect(committed()).toBe('5');
  });

  it('dead-letters an event whose values the state table refuses instead of retrying it for ever', async () => {
    const { kafka, put, committed } = await readerEvents(2);
    const refuse: VerifierStateStore = {
      load: async () => undefined,
      record: async (change) => {
        if (change.state.client_seq === 1) throw Object.assign(new Error('integer out of range'), { code: '22003' });
      },
    };
    const { metrics } = await startVerifier(kafka, { stateStore: refuse });
    put(1, 2);
    await kafka.drainAll();
    expect(kafka.messages(T.toolCallsDlq)[0]!.headers).toMatchObject({ 'dlq-reason': 'schema_validation' });
    expect(result(metrics, 'dead_lettered')).toBe(1);
    expect(committed()).toBe('2');
  });
});
