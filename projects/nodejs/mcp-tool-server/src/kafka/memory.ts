// Author: Animesh Kumar Dubey

/**
 * In-memory stand-in for a Kafka cluster, implementing the same small client interface as the
 * kafkajs adapter. Used by the unit tests and by `npm run kafka-demo`; never by a real deployment.
 *
 * What it models: topics with a fixed number of partitions, a key-hash partitioner (stable, but
 * SHA-256 rather than Kafka's murmur2), per-group committed offsets, redelivery from the last
 * committed offset after a handler fails (as after a consumer restart), and a broker that can be
 * taken down or made to hang. What it does not model: rebalancing, replication, transactions.
 */
import { createHash } from 'node:crypto';
import type { ConsumerClient, Headers, IncomingMessage, KafkaClients, OutgoingMessage, ProducerClient } from './types.js';

interface Stored {
  key: string | null;
  value: string | null;
  headers: Headers;
}

export class BrokerDownError extends Error {
  constructor() {
    super('broker unavailable (in-memory broker is down)');
    this.name = 'BrokerDownError';
  }
}

export class InMemoryKafka implements KafkaClients {
  private readonly logs = new Map<string, Stored[][]>();
  private readonly committed = new Map<string, string>();
  private gate: Promise<void> | undefined;
  readonly consumers: InMemoryConsumer[] = [];
  /** While true, connect() and send() reject, like an unreachable broker. */
  down = false;
  /** Total messages accepted, across topics. */
  appended = 0;

  constructor(readonly partitions = 3) {}

  producer(): ProducerClient {
    return new InMemoryProducer(this);
  }

  consumer(groupId: string): InMemoryConsumer {
    const consumer = new InMemoryConsumer(this, groupId);
    this.consumers.push(consumer);
    return consumer;
  }

  /** Makes every send wait until the returned function is called (a slow or stuck broker). */
  hold(): () => void {
    let release!: () => void;
    this.gate = new Promise<void>((resolve) => {
      release = () => {
        this.gate = undefined;
        resolve();
      };
    });
    return release;
  }

  partitionFor(key: string | null): number {
    if (key === null) return 0;
    return createHash('sha256').update(key).digest().readUInt32BE(0) % this.partitions;
  }

  log(topic: string): Stored[][] {
    let parts = this.logs.get(topic);
    if (!parts) {
      parts = Array.from({ length: this.partitions }, () => []);
      this.logs.set(topic, parts);
    }
    return parts;
  }

  async accept(topic: string, messages: OutgoingMessage[]): Promise<void> {
    if (this.gate) await this.gate;
    if (this.down) throw new BrokerDownError();
    for (const m of messages) this.append(topic, { key: m.key, value: m.value, headers: { ...m.headers } });
  }

  /** Appends a raw record (tests use it for poison messages). Returns its partition and offset. */
  append(topic: string, record: Stored, partition = this.partitionFor(record.key)): { partition: number; offset: string } {
    const part = this.log(topic)[partition];
    if (!part) throw new Error(`no partition ${partition} in ${topic}`);
    part.push(record);
    this.appended += 1;
    return { partition, offset: String(part.length - 1) };
  }

  /** Overwrites a stored value in place, to simulate tampering with a record. */
  overwrite(topic: string, partition: number, offset: number, value: string): void {
    const rec = this.log(topic)[partition]?.[offset];
    if (!rec) throw new Error(`no record ${topic}/${partition}/${offset}`);
    rec.value = value;
  }

  /** Every record of a topic, partition by partition, as a consumer would see it. */
  messages(topic: string): IncomingMessage[] {
    return this.log(topic).flatMap((part, partition) =>
      part.map((r, offset) => ({ topic, partition, offset: String(offset), key: r.key, value: r.value, headers: { ...r.headers } })),
    );
  }

  committedOffset(groupId: string, topic: string, partition: number): string | undefined {
    return this.committed.get(`${groupId}|${topic}|${partition}`);
  }

  commit(groupId: string, topic: string, partition: number, next: string): void {
    this.committed.set(`${groupId}|${topic}|${partition}`, next);
  }

  /** Lets every running consumer read until no consumer makes progress (follows chains of events). */
  async drainAll(maxRounds = 50): Promise<number> {
    let total = 0;
    for (let round = 0; round < maxRounds; round += 1) {
      let progressed = 0;
      for (const c of this.consumers) progressed += await c.drain();
      total += progressed;
      if (progressed === 0) return total;
    }
    throw new Error('drainAll did not settle');
  }
}

class InMemoryProducer implements ProducerClient {
  constructor(private readonly kafka: InMemoryKafka) {}

  async connect(): Promise<void> {
    if (this.kafka.down) throw new BrokerDownError();
  }

  send(topic: string, messages: OutgoingMessage[]): Promise<void> {
    return this.kafka.accept(topic, messages);
  }

  async disconnect(): Promise<void> {}
}

export class InMemoryConsumer implements ConsumerClient {
  private topics: string[] = [];
  private fromBeginning = false;
  private handler: ((m: IncomingMessage) => Promise<void>) | undefined;
  private readonly positions = new Map<string, number>();
  private readonly starts = new Map<string, number>();
  private lagListener: ((topic: string, partition: number, lag: number) => void) | undefined;
  connected = false;
  delivered = 0;

  constructor(
    private readonly kafka: InMemoryKafka,
    readonly groupId: string,
  ) {}

  async connect(): Promise<void> {
    if (this.kafka.down) throw new BrokerDownError();
    this.connected = true;
  }

  async subscribe(topics: string[], fromBeginning: boolean): Promise<void> {
    this.topics = topics;
    this.fromBeginning = fromBeginning;
    for (const topic of topics) {
      this.kafka.log(topic).forEach((part, partition) => {
        const committed = this.kafka.committedOffset(this.groupId, topic, partition);
        const start = committed !== undefined ? Number(committed) : fromBeginning ? 0 : part.length;
        this.positions.set(`${topic}|${partition}`, start);
        this.starts.set(`${topic}|${partition}`, start);
      });
    }
  }

  async run(handler: (m: IncomingMessage) => Promise<void>): Promise<void> {
    this.handler = handler;
  }

  async commit(topic: string, partition: number, next: string): Promise<void> {
    this.kafka.commit(this.groupId, topic, partition, next);
  }

  onLag(listener: (topic: string, partition: number, lag: number) => void): void {
    this.lagListener = listener;
  }

  async disconnect(): Promise<void> {
    this.connected = false;
    this.handler = undefined;
  }

  /**
   * Delivers every available message once, in offset order per partition. If the handler throws,
   * the positions go back to the committed offsets (what a restarted consumer would read) and the
   * error is rethrown.
   */
  async drain(): Promise<number> {
    if (!this.handler) return 0;
    let count = 0;
    for (const topic of this.topics) {
      const parts = this.kafka.log(topic);
      for (let partition = 0; partition < parts.length; partition += 1) {
        const id = `${topic}|${partition}`;
        const part = parts[partition] ?? [];
        let pos = this.positions.get(id) ?? (this.fromBeginning ? 0 : part.length);
        while (pos < part.length) {
          const rec = part[pos]!;
          try {
            await this.handler({ topic, partition, offset: String(pos), key: rec.key, value: rec.value, headers: { ...rec.headers } });
          } catch (err) {
            this.rewind();
            throw err;
          }
          pos += 1;
          count += 1;
          this.delivered += 1;
          this.positions.set(id, pos);
        }
        this.lagListener?.(topic, partition, part.length - pos);
      }
    }
    return count;
  }

  /** Back to the committed offsets, as after a crash and restart. */
  rewind(): void {
    for (const topic of this.topics) {
      this.kafka.log(topic).forEach((_part, partition) => {
        const committed = this.kafka.committedOffset(this.groupId, topic, partition);
        const id = `${topic}|${partition}`;
        this.positions.set(id, committed !== undefined ? Number(committed) : (this.starts.get(id) ?? 0));
      });
    }
  }
}
