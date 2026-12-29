// Tests for the kafkajs adapter, Kafka settings and the consumer loop's offset
// commits.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it, vi } from 'vitest';
import { startConsumer } from '../src/events/consumer.js';
import { createKafkaRuntime } from '../src/events/runtime.js';
import { DEFAULT_TOPICS, loadKafkaSettings } from '../src/kafka/config.js';
import { ACKS_ALL, kafkajsClients, KafkajsConsumer, KafkajsProducer } from '../src/kafka/kafkajs.js';
import { InMemoryKafka } from '../src/kafka/memory.js';
import { nextOffset, type IncomingMessage } from '../src/kafka/types.js';
import { Metrics } from '../src/metrics.js';

/** Records what the adapter passes to the kafkajs objects. */
function fakeKafkajs() {
  const calls: { method: string; args: unknown[] }[] = [];
  const listeners: Record<string, (e: unknown) => void> = {};
  let runConfig: any;
  const producer = {
    connect: async () => void calls.push({ method: 'producer.connect', args: [] }),
    send: async (record: unknown) => {
      calls.push({ method: 'producer.send', args: [record] });
      return [];
    },
    disconnect: async () => void calls.push({ method: 'producer.disconnect', args: [] }),
  };
  const consumer = {
    events: { END_BATCH_PROCESS: 'consumer.end_batch_process', CRASH: 'consumer.crash' },
    connect: async () => void calls.push({ method: 'consumer.connect', args: [] }),
    subscribe: async (s: unknown) => void calls.push({ method: 'consumer.subscribe', args: [s] }),
    run: async (config: unknown) => {
      runConfig = config;
    },
    commitOffsets: async (o: unknown) => void calls.push({ method: 'consumer.commitOffsets', args: [o] }),
    disconnect: async () => void calls.push({ method: 'consumer.disconnect', args: [] }),
    on: (name: string, fn: (e: unknown) => void) => {
      listeners[name] = fn;
      return () => undefined;
    },
  };
  const kafka = {
    producer: (config: unknown) => {
      calls.push({ method: 'kafka.producer', args: [config] });
      return producer;
    },
    consumer: (config: unknown) => {
      calls.push({ method: 'kafka.consumer', args: [config] });
      return consumer;
    },
  };
  return { kafka, producer, consumer, calls, listeners, runConfig: () => runConfig };
}

describe('kafkajs adapter', () => {
  it('creates an idempotent producer and sends with acks=all, key, value and headers', async () => {
    const f = fakeKafkajs();
    const clients = kafkajsClients(f.kafka as never);
    const producer = clients.producer();
    await producer.connect();
    await producer.send('mcp.tool-calls', [{ key: 'ops', value: '{"a":1}', headers: { 'schema-version': '1' } }]);
    expect(f.calls[0]).toEqual({ method: 'kafka.producer', args: [{ idempotent: true, maxInFlightRequests: 1 }] });
    expect(f.calls.find((c) => c.method === 'producer.send')!.args[0]).toEqual({
      topic: 'mcp.tool-calls',
      acks: ACKS_ALL,
      messages: [{ key: 'ops', value: '{"a":1}', headers: { 'schema-version': '1' } }],
    });
    expect(ACKS_ALL).toBe(-1);
    expect(producer).toBeInstanceOf(KafkajsProducer);
  });

  it('runs the consumer without auto-commit, maps messages to strings and commits explicit offsets', async () => {
    const f = fakeKafkajs();
    const consumer = kafkajsClients(f.kafka as never).consumer('mcp-audit-verifier');
    expect(consumer).toBeInstanceOf(KafkajsConsumer);
    expect(f.calls[0]!.args[0]).toMatchObject({ groupId: 'mcp-audit-verifier' });
    await consumer.subscribe(['mcp.tool-calls'], true);
    expect(f.calls.at(-1)).toEqual({ method: 'consumer.subscribe', args: [{ topics: ['mcp.tool-calls'], fromBeginning: true }] });

    const seen: IncomingMessage[] = [];
    await consumer.run(async (m) => void seen.push(m));
    const config = f.runConfig();
    expect(config.autoCommit).toBe(false);
    expect(config.partitionsConsumedConcurrently).toBe(1);
    await config.eachMessage({
      topic: 'mcp.tool-calls',
      partition: 2,
      message: {
        key: Buffer.from('ops'),
        value: Buffer.from('{"x":1}'),
        offset: '41',
        timestamp: '0',
        attributes: 0,
        headers: { 'schema-version': Buffer.from('1'), multi: [Buffer.from('a'), Buffer.from('b')], gone: undefined },
      },
    });
    expect(seen).toEqual([
      { topic: 'mcp.tool-calls', partition: 2, offset: '41', key: 'ops', value: '{"x":1}', headers: { 'schema-version': '1', multi: 'a' } },
    ]);
    await config.eachMessage({ topic: 't', partition: 0, message: { key: null, value: null, offset: '0', timestamp: '0', attributes: 0, headers: {} } });
    expect(seen[1]).toMatchObject({ key: null, value: null });

    await consumer.commit('mcp.tool-calls', 2, nextOffset('41'));
    expect(f.calls.at(-1)).toEqual({ method: 'consumer.commitOffsets', args: [[{ topic: 'mcp.tool-calls', partition: 2, offset: '42' }]] });

    const lags: [string, number, number][] = [];
    consumer.onLag?.((t, p, lag) => lags.push([t, p, lag]));
    f.listeners['consumer.end_batch_process']!({ payload: { topic: 'mcp.tool-calls', partition: 2, offsetLag: '17' } });
    expect(lags).toEqual([['mcp.tool-calls', 2, 17]]);
  });

  it('computes the next offset as an int64 string', () => {
    expect(nextOffset('9223372036854775806')).toBe('9223372036854775807');
  });
});

describe('a consumer that kafkajs gave up on', () => {
  const crash = (f: ReturnType<typeof fakeKafkajs>, restart: boolean) =>
    f.listeners['consumer.crash']!({ payload: { error: new Error('SASL authentication failed'), groupId: 'g', restart } });

  it('is reported, and one that kafkajs restarts by itself is not', async () => {
    const f = fakeKafkajs();
    const stopped: string[] = [];
    await startConsumer({
      consumer: kafkajsClients(f.kafka as never).consumer('g'),
      group: 'g',
      topics: ['t'],
      fromBeginning: true,
      metrics: new Metrics(),
      handle: async () => undefined,
      onStopped: (err) => void stopped.push(err.message),
    });
    crash(f, true);
    expect(stopped).toEqual([]);
    crash(f, false);
    expect(stopped).toEqual(['SASL authentication failed']);
  });

  it('is replaced by a new one in the server, and /health says so meanwhile', async () => {
    vi.useFakeTimers();
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    try {
      const f = fakeKafkajs();
      const runtime = createKafkaRuntime(kafkajsClients(f.kafka as never), loadKafkaSettings({ KAFKA_ENABLED: 'true' }), new Metrics(), { statusGroup: 'status' });
      const consumers = () => f.calls.filter((c) => c.method === 'kafka.consumer').length;
      runtime.start();
      await vi.advanceTimersByTimeAsync(0);
      expect(runtime.health()).toMatchObject({ status_consumer_running: true });
      crash(f, false);
      expect(runtime.health()).toMatchObject({ status_consumer_running: false });
      await vi.advanceTimersByTimeAsync(1000);
      expect(runtime.health()).toMatchObject({ status_consumer_running: true });
      expect(consumers()).toBe(2);
      expect(runtime.health()).not.toHaveProperty('brokers'); // /health needs no key
      await runtime.close(10);
      crash(f, false);
      await vi.advanceTimersByTimeAsync(60_000);
      expect(consumers()).toBe(2);
    } finally {
      warn.mockRestore();
      vi.useRealTimers();
    }
  });

  it('is replaced once, however many starts failed before, and the wait starts again after a healthy run', async () => {
    vi.useFakeTimers();
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    try {
      const f = fakeKafkajs();
      const made: { crash: ((e: unknown) => void)[]; disconnected: boolean }[] = [];
      let failing = 2;
      const kafka = {
        ...f.kafka,
        consumer: () => {
          const state = { crash: [] as ((e: unknown) => void)[], disconnected: false };
          made.push(state);
          return {
            ...f.consumer,
            connect: async () => {
              if (failing-- > 0) throw new Error('broker down');
            },
            disconnect: async () => void (state.disconnected = true),
            on: (name: string, fn: (e: unknown) => void) => void (name === 'consumer.crash' && state.crash.push(fn)),
          };
        },
      };
      const runtime = createKafkaRuntime(kafkajsClients(kafka as never), loadKafkaSettings({ KAFKA_ENABLED: 'true' }), new Metrics(), { statusGroup: 'status' });
      const crashLast = () => {
        for (const fn of [...made.at(-1)!.crash]) fn({ payload: { error: new Error('rejected'), restart: false } });
      };
      runtime.start();
      await vi.advanceTimersByTimeAsync(3000); // fails, 1 s, fails, 2 s, runs
      expect(runtime.health()).toMatchObject({ status_consumer_running: true });
      expect(made.map((c) => [c.crash.length, c.disconnected])).toEqual([[1, true], [1, true], [1, false]]);
      crashLast();
      await vi.advanceTimersByTimeAsync(60_000);
      expect(made).toHaveLength(4);
      expect(runtime.health()).toMatchObject({ status_consumer_running: true });
      warn.mockClear();
      await vi.advanceTimersByTimeAsync(60_000);
      crashLast();
      expect(warn.mock.calls.flat().filter((m) => String(m).includes('status consumer'))).toEqual(['kafka status consumer: stopped, starting a new one in 1000 ms: rejected']);
      await runtime.close(10);
    } finally {
      warn.mockRestore();
      vi.useRealTimers();
    }
  });
});

describe('Kafka settings', () => {
  it('is off by default with the documented topic names', () => {
    const s = loadKafkaSettings({});
    expect(s.enabled).toBe(false);
    expect(s.brokers).toEqual(['localhost:9092']);
    expect(s.topics).toEqual(DEFAULT_TOPICS);
    expect(s).toMatchObject({ bufferMax: 10_000, batchSize: 100, verifierGroup: 'mcp-audit-verifier', workerGroup: 'mcp-ticket-worker' });
  });

  it('reads brokers, topic overrides and limits, and rejects bad values', () => {
    const s = loadKafkaSettings({
      KAFKA_ENABLED: 'true',
      KAFKA_BOOTSTRAP_SERVERS: 'k1:9092, k2:9092',
      KAFKA_TOPIC_TOOL_CALLS: 'test.calls',
      KAFKA_BUFFER_MAX: '5',
    });
    expect(s).toMatchObject({ enabled: true, brokers: ['k1:9092', 'k2:9092'], bufferMax: 5 });
    expect(s.topics.toolCalls).toBe('test.calls');
    expect(() => loadKafkaSettings({ KAFKA_ENABLED: 'maybe' })).toThrow(/KAFKA_ENABLED/);
    expect(() => loadKafkaSettings({ KAFKA_BUFFER_MAX: '0' })).toThrow(/KAFKA_BUFFER_MAX/);
    expect(() => loadKafkaSettings({ KAFKA_BOOTSTRAP_SERVERS: ' , ' })).toThrow(/at least one broker/);
  });
});

describe('consumer loop', () => {
  it('commits an offset only after the handler succeeded, so a failure is redelivered', async () => {
    const kafka = new InMemoryKafka(1);
    for (const v of ['a', 'b', 'c']) kafka.append('t', { key: 'k', value: v, headers: {} });
    const consumer = kafka.consumer('g');
    const handled: string[] = [];
    let failOn: string | undefined = 'b';
    await startConsumer({
      consumer,
      group: 'g',
      topics: ['t'],
      fromBeginning: true,
      metrics: new Metrics(),
      handle: async (m) => {
        if (m.value === failOn) throw new Error('boom');
        handled.push(m.value!);
      },
    });
    await expect(consumer.drain()).rejects.toThrow('boom');
    expect(handled).toEqual(['a']);
    expect(kafka.committedOffset('g', 't', 0)).toBe('1'); // after "a", not after "b"
    failOn = undefined;
    await consumer.drain(); // what a restarted consumer reads: from the committed offset
    expect(handled).toEqual(['a', 'b', 'c']);
    expect(kafka.committedOffset('g', 't', 0)).toBe('3');
  });
});
