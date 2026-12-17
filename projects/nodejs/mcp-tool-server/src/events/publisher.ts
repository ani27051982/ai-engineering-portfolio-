// Author: Animesh Kumar Dubey

/**
 * Producer side: one shared connection, and a bounded buffer that sends tool-call events in the
 * background so a slow or absent broker never delays or fails a tool call.
 */
import type { Metrics } from '../metrics.js';
import type { OutgoingMessage, ProducerClient } from '../kafka/types.js';

export const sleep = (ms: number): Promise<void> =>
  new Promise((resolve) => {
    const t = setTimeout(resolve, ms);
    t.unref?.();
  });

/** Connects once on first use and reconnects on the next use after a failed connect. */
export class SharedProducer {
  private connecting: Promise<void> | undefined;
  connected = false;

  constructor(readonly client: ProducerClient) {}

  ensureConnected(): Promise<void> {
    if (this.connected) return Promise.resolve();
    this.connecting ??= this.client
      .connect()
      .then(() => {
        this.connected = true;
      })
      .finally(() => {
        this.connecting = undefined;
      });
    return this.connecting;
  }

  async send(topic: string, messages: OutgoingMessage[]): Promise<void> {
    await this.ensureConnected();
    await this.client.send(topic, messages);
  }

  async disconnect(): Promise<void> {
    if (!this.connected) return;
    this.connected = false;
    await this.client.disconnect();
  }
}

/** Rejects with a timeout error if `p` has not settled in time; `p` itself is left running. */
export async function withTimeout<T>(p: Promise<T>, ms: number, what: string): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${what} timed out after ${ms} ms`)), ms);
  });
  p.catch(() => undefined); // a late rejection after the timeout must not become unhandled
  try {
    return await Promise.race([p, timeout]);
  } finally {
    clearTimeout(timer);
  }
}

export interface PublisherOptions {
  bufferMax: number;
  batchSize: number;
  /** After this long a send is counted as stalled; the publisher keeps waiting for it. */
  sendTimeoutMs: number;
  retryBaseMs?: number;
  retryMaxMs?: number;
}

interface Queued {
  topic: string;
  message: OutgoingMessage;
}

const DROP_HELP = 'Events not published: buffer_full, invalid (failed schema validation) or shutdown';
const ERR_HELP = 'Failed or stalled Kafka sends, retried with backoff';

/**
 * A FIFO of at most `bufferMax` messages with one send in flight. Messages leave the buffer only
 * once the broker acknowledged them; a failed send is retried with exponential backoff, so delivery
 * is at least once (a retry after a lost acknowledgement may duplicate, which consumers detect by
 * client_seq). When the buffer is full, new messages are dropped and counted, never awaited.
 */
export class BufferedPublisher {
  private readonly queue: Queued[] = [];
  private pumping: Promise<void> | undefined;
  private closed = false;
  private wake: (() => void) | undefined;
  private failing = false;

  constructor(
    private readonly producer: SharedProducer,
    private readonly metrics: Metrics,
    private readonly opts: PublisherOptions,
  ) {
    for (const reason of ['buffer_full', 'invalid', 'shutdown']) metrics.inc('mcp_kafka_events_dropped_total', DROP_HELP, { reason }, 0);
    metrics.gauge('mcp_kafka_buffer_depth', 'Events waiting in the in-memory Kafka buffer', () => this.queue.length);
    metrics.gauge('mcp_kafka_producer_connected', '1 when the Kafka producer is connected', () => (producer.connected ? 1 : 0));
  }

  get depth(): number {
    return this.queue.length;
  }

  /** Never throws and never waits. Returns false when the message was dropped. */
  enqueue(topic: string, message: OutgoingMessage): boolean {
    if (this.closed) return this.drop('shutdown');
    if (this.queue.length >= this.opts.bufferMax) return this.drop('buffer_full');
    this.queue.push({ topic, message });
    this.kick();
    return true;
  }

  drop(reason: 'buffer_full' | 'invalid' | 'shutdown', count = 1): false {
    this.metrics.inc('mcp_kafka_events_dropped_total', DROP_HELP, { reason }, count);
    return false;
  }

  private kick(): void {
    if (this.pumping) return;
    this.pumping = this.pump().finally(() => {
      this.pumping = undefined;
      if (this.queue.length > 0 && !this.closed) this.kick();
    });
  }

  private async pump(): Promise<void> {
    let backoff = this.opts.retryBaseMs ?? 200;
    while (this.queue.length > 0) {
      const first = this.queue[0]!;
      let n = 1;
      while (n < this.opts.batchSize && n < this.queue.length && this.queue[n]!.topic === first.topic) n += 1;
      const batch = this.queue.slice(0, n);
      try {
        await this.sendWatched(first.topic, batch.map((q) => q.message));
        this.queue.splice(0, n);
        this.metrics.inc('mcp_kafka_events_published_total', 'Events acknowledged by Kafka', { topic: first.topic }, n);
        backoff = this.opts.retryBaseMs ?? 200;
        if (this.failing) console.warn('kafka publisher: sends succeed again');
        this.failing = false;
      } catch (err) {
        this.metrics.inc('mcp_kafka_publish_errors_total', ERR_HELP, { topic: first.topic, kind: 'error' });
        if (!this.failing) console.warn(`kafka publisher: send failed, buffering and retrying: ${err instanceof Error ? err.message : String(err)}`);
        this.failing = true;
        if (this.closed) return;
        await new Promise<void>((resolve) => {
          const t = setTimeout(resolve, backoff);
          t.unref?.();
          this.wake = () => {
            clearTimeout(t);
            resolve();
          };
        });
        this.wake = undefined;
        backoff = Math.min(backoff * 2, this.opts.retryMaxMs ?? 10_000);
      }
    }
  }

  /** Sends, and counts a stall if the broker has not answered within sendTimeoutMs. */
  private async sendWatched(topic: string, messages: OutgoingMessage[]): Promise<void> {
    const send = this.producer.send(topic, messages);
    let timer: NodeJS.Timeout | undefined;
    const stalled = new Promise<'stalled'>((resolve) => {
      timer = setTimeout(() => resolve('stalled'), this.opts.sendTimeoutMs);
      timer.unref?.();
    });
    try {
      const first = await Promise.race([send.then(() => 'sent' as const), stalled]);
      if (first === 'stalled') {
        this.metrics.inc('mcp_kafka_publish_errors_total', ERR_HELP, { topic, kind: 'stalled' });
        await send;
      }
    } finally {
      clearTimeout(timer);
    }
  }

  /** Waits until the buffer is empty or the timeout passes. Returns true when everything was sent. */
  async flush(timeoutMs: number): Promise<boolean> {
    const deadline = Date.now() + timeoutMs;
    while (this.queue.length > 0 && Date.now() < deadline) {
      this.kick();
      await Promise.race([this.pumping, sleep(Math.min(50, Math.max(1, deadline - Date.now())))]);
    }
    return this.queue.length === 0;
  }

  /** Stops accepting, tries to send what is buffered, counts the rest as dropped. */
  async close(timeoutMs: number): Promise<void> {
    await this.flush(timeoutMs);
    this.closed = true;
    this.wake?.();
    if (this.queue.length > 0) {
      console.warn(`kafka publisher: ${this.queue.length} events not sent before shutdown`);
      this.drop('shutdown', this.queue.length);
      this.queue.length = 0;
    }
  }
}
