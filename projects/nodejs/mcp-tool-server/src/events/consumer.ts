// Author: Animesh Kumar Dubey

/**
 * Consumer side building blocks shared by the verifier, the ticket worker and the server's
 * ticket-status read model: commit after processing, retries with backoff, dead-lettering.
 */
import type { Metrics } from '../metrics.js';
import { nextOffset, type ConsumerClient, type IncomingMessage } from '../kafka/types.js';
import type { SharedProducer } from './publisher.js';

/** A backoff wait that keeps the process alive (a retry in progress is work in progress). */
const delay = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

export interface ConsumerLoop {
  consumer: ConsumerClient;
  group: string;
  topics: string[];
  fromBeginning: boolean;
  metrics: Metrics;
  /**
   * Throwing means "not processed": the offset is not committed and the message comes back. A returned
   * offset is committed instead of the next one, when an earlier message is still being held.
   */
  handle(message: IncomingMessage): Promise<string | void>;
  /** Called when the consumer stopped for good after an error the client does not retry. */
  onStopped?: (err: Error) => void;
}

/**
 * Connects, subscribes and runs. Each message is handled, and only after the handler succeeded is
 * the next offset committed (at-least-once). A handler that throws leaves the offset where it was;
 * kafkajs then restarts the consumer from the committed offset and the message is redelivered, so
 * handlers must be idempotent.
 */
export async function startConsumer(loop: ConsumerLoop): Promise<void> {
  const { consumer, group, metrics } = loop;
  consumer.onLag?.((topic, partition, lag) =>
    metrics.set('mcp_kafka_consumer_lag', 'Messages not yet consumed, per partition (from the last fetched batch)', { group, topic, partition: String(partition) }, lag),
  );
  if (loop.onStopped) consumer.onStopped?.(loop.onStopped);
  await consumer.connect();
  await consumer.subscribe(loop.topics, loop.fromBeginning);
  await consumer.run(async (message) => {
    let commitTo: string | void;
    try {
      commitTo = await loop.handle(message);
    } catch (err) {
      metrics.inc('mcp_kafka_consumer_failures_total', 'Messages whose processing failed and will be redelivered', { group, topic: message.topic });
      throw err;
    }
    await consumer.commit(message.topic, message.partition, commitTo ?? nextOffset(message.offset));
    metrics.inc('mcp_kafka_consumer_messages_total', 'Messages processed and committed', { group, topic: message.topic });
  });
}

export interface RetryOptions {
  attempts: number;
  baseMs: number;
  maxMs?: number;
  sleep?: (ms: number) => Promise<void>;
  /** Errors that are thrown at once instead of using up an attempt. */
  giveUp?: (err: unknown) => boolean;
}

export type RetryResult<T> = { ok: true; value: T; attempts: number } | { ok: false; error: Error; attempts: number };

/** Runs `fn` up to `attempts` times with exponential backoff (base, 2x base, 4x base, ... capped). */
export async function withRetries<T>(fn: (attempt: number) => Promise<T> | T, opts: RetryOptions): Promise<RetryResult<T>> {
  const wait = opts.sleep ?? delay;
  let lastError: Error = new Error('no attempts');
  for (let attempt = 1; attempt <= opts.attempts; attempt += 1) {
    try {
      return { ok: true, value: await fn(attempt), attempts: attempt };
    } catch (err) {
      if (opts.giveUp?.(err)) throw err;
      lastError = err instanceof Error ? err : new Error(String(err));
      if (attempt < opts.attempts) await wait(Math.min(opts.baseMs * 2 ** (attempt - 1), opts.maxMs ?? 30_000));
    }
  }
  return { ok: false, error: lastError, attempts: opts.attempts };
}

export const DLQ_HEADER = {
  originalTopic: 'dlq-original-topic',
  originalPartition: 'dlq-original-partition',
  originalOffset: 'dlq-original-offset',
  consumerGroup: 'dlq-consumer-group',
  reason: 'dlq-reason',
  error: 'dlq-error',
  attempts: 'dlq-attempts',
  failedAt: 'dlq-failed-at',
} as const;

/**
 * Copies a message to a dead-letter topic: the original key, value and headers unchanged, plus
 * headers saying where it came from and why it failed. Throws if the DLQ write fails, so the
 * caller does not commit and the message is retried rather than lost.
 */
export async function deadLetter(
  producer: SharedProducer,
  dlqTopic: string,
  message: IncomingMessage,
  info: { group: string; reason: string; error: string; attempts: number; at: Date },
): Promise<void> {
  await producer.send(dlqTopic, [
    {
      key: message.key,
      value: message.value ?? '',
      headers: {
        ...message.headers,
        [DLQ_HEADER.originalTopic]: message.topic,
        [DLQ_HEADER.originalPartition]: String(message.partition),
        [DLQ_HEADER.originalOffset]: message.offset,
        [DLQ_HEADER.consumerGroup]: info.group,
        [DLQ_HEADER.reason]: info.reason,
        [DLQ_HEADER.error]: info.error.slice(0, 500),
        [DLQ_HEADER.attempts]: String(info.attempts),
        [DLQ_HEADER.failedAt]: info.at.toISOString(),
      },
    },
  ]);
}
