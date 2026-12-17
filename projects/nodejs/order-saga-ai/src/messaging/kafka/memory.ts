// In-memory Kafka stand-in with keyed partitions, consumer groups and committed
// offsets for tests.
//
// Author: Animesh Kumar Dubey

import type {
  AdminPort,
  CommittedOffset,
  ConsumerPort,
  IncomingRecord,
  KafkaPort,
  PartitionOffsets,
  ProducerPort,
  RecordAck,
  RecordHandler,
  TopicBatch,
  TopicSpec,
  WireHeaders,
} from "./client.js";

interface StoredRecord {
  key: string | null;
  value: string | null;
  headers: WireHeaders;
  timestamp: string;
}

export class BrokerUnavailable extends Error {
  constructor() {
    super("in-memory broker unavailable");
    this.name = "BrokerUnavailable";
  }
}

/** FNV-1a, 32 bit. Stable for a key, so a key always maps to the same partition. */
export function hashKey(key: string): number {
  let h = 0x811c9dc5;
  for (let i = 0; i < key.length; i++) {
    h ^= key.charCodeAt(i);
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h >>> 0;
}

const tp = (topic: string, partition: number) => `${topic}:${partition}`;

/**
 * An in-process stand-in for a Kafka cluster, implementing the same KafkaPort as the kafkajs
 * adapter. It keeps what the transport relies on: topics split into partitions by key hash, an
 * append-only log per partition, consumer groups whose members share the partitions, offsets that
 * move only on an explicit commit, and redelivery from the committed offset after a restart or a
 * rebalance. It is not a broker: no replication, no retention, no network. Used by the unit tests
 * and the offline demo (`npm run demo -- --kafka-memory`).
 */
export class InMemoryKafka implements KafkaPort {
  readonly name = "in-memory";
  /** When false, every producer send, connect, commit and admin call fails as if the broker were down. */
  available = true;
  /** The next n producer sends fail, then sends succeed again. */
  failNextSends = 0;
  private readonly logs = new Map<string, StoredRecord[][]>();
  private readonly committed = new Map<string, Map<string, number>>();
  private readonly members = new Map<string, MemoryConsumer[]>();
  private readonly generations = new Map<string, number>();
  private waiters: (() => void)[] = [];
  private roundRobin = 0;

  constructor(readonly defaultPartitions = 3) {}

  producer(): ProducerPort {
    return new MemoryProducer(this);
  }

  consumer(groupId: string): ConsumerPort {
    return new MemoryConsumer(this, groupId);
  }

  admin(): AdminPort {
    return new MemoryAdmin(this);
  }

  check(): void {
    if (!this.available) throw new BrokerUnavailable();
  }

  createTopic(topic: string, partitions = this.defaultPartitions): void {
    if (!this.logs.has(topic)) this.logs.set(topic, Array.from({ length: partitions }, () => []));
  }

  topicNames(): string[] {
    return [...this.logs.keys()].sort();
  }

  deleteTopic(topic: string): void {
    this.logs.delete(topic);
    for (const offsets of this.committed.values()) {
      for (const key of [...offsets.keys()]) if (key.startsWith(`${topic}:`)) offsets.delete(key);
    }
  }

  groupIds(): string[] {
    return [...new Set([...this.committed.keys(), ...this.members.keys()])].sort();
  }

  deleteGroup(groupId: string): void {
    this.committed.delete(groupId);
  }

  partitions(topic: string): StoredRecord[][] {
    this.createTopic(topic); // like a broker with auto.create.topics.enable
    return this.logs.get(topic)!;
  }

  partitionFor(topic: string, key: string | null): number {
    const count = this.partitions(topic).length;
    return key === null ? this.roundRobin++ % count : hashKey(key) % count;
  }

  append(topic: string, record: StoredRecord): { partition: number; offset: number } {
    const partition = this.partitionFor(topic, record.key);
    const log = this.partitions(topic)[partition]!;
    log.push(record);
    this.wake();
    return { partition, offset: log.length - 1 };
  }

  /** Every record of a topic, partition by partition, for tests and the demo. */
  records(topic: string): IncomingRecord[] {
    return this.partitions(topic).flatMap((log, partition) =>
      log.map((r, offset) => ({ topic, partition, offset: String(offset), ...r })),
    );
  }

  committedOffset(groupId: string, topic: string, partition: number): number | undefined {
    return this.committed.get(groupId)?.get(tp(topic, partition));
  }

  commit(groupId: string, topic: string, partition: number, next: number): void {
    this.check();
    let offsets = this.committed.get(groupId);
    if (!offsets) this.committed.set(groupId, (offsets = new Map()));
    offsets.set(tp(topic, partition), next);
  }

  join(groupId: string, member: MemoryConsumer): void {
    this.members.set(groupId, [...(this.members.get(groupId) ?? []), member]);
    this.rebalance(groupId);
  }

  leave(groupId: string, member: MemoryConsumer): void {
    this.members.set(groupId, (this.members.get(groupId) ?? []).filter((m) => m !== member));
    this.rebalance(groupId);
  }

  generation(groupId: string): number {
    return this.generations.get(groupId) ?? 0;
  }

  private rebalance(groupId: string): void {
    this.generations.set(groupId, this.generation(groupId) + 1);
    this.wake();
  }

  /** Partitions of the subscribed topics, spread over the group's members in join order. */
  assignment(groupId: string, member: MemoryConsumer, topics: string[]): { topic: string; partition: number }[] {
    const members = this.members.get(groupId) ?? [];
    const index = members.indexOf(member);
    if (index < 0) return [];
    const all = topics.flatMap((topic) => this.partitions(topic).map((_, partition) => ({ topic, partition })));
    return all.filter((_, i) => i % members.length === index);
  }

  /** Resolves on the next append or rebalance, or after maxWaitMs. */
  waitForChange(maxWaitMs: number): Promise<void> {
    return new Promise((resolve) => {
      const timer = setTimeout(done, maxWaitMs);
      function done() {
        clearTimeout(timer);
        resolve();
      }
      this.waiters.push(done);
    });
  }

  private wake(): void {
    const waiters = this.waiters;
    this.waiters = [];
    for (const w of waiters) w();
  }
}

class MemoryProducer implements ProducerPort {
  constructor(private readonly kafka: InMemoryKafka) {}

  async connect(): Promise<void> {
    this.kafka.check();
  }

  async send(batches: TopicBatch[]): Promise<RecordAck[]> {
    this.kafka.check();
    if (this.kafka.failNextSends > 0) {
      this.kafka.failNextSends--;
      throw new BrokerUnavailable();
    }
    const acks = new Map<string, RecordAck>();
    for (const batch of batches) {
      for (const m of batch.messages) {
        const { partition, offset } = this.kafka.append(batch.topic, {
          key: m.key,
          value: m.value,
          headers: { ...m.headers },
          timestamp: String(Date.now()),
        });
        const k = tp(batch.topic, partition);
        if (!acks.has(k)) acks.set(k, { topic: batch.topic, partition, baseOffset: String(offset) });
      }
    }
    return [...acks.values()];
  }

  async listTopics(): Promise<string[]> {
    this.kafka.check();
    return this.kafka.topicNames();
  }

  async deleteTopics(topics: string[]): Promise<void> {
    this.kafka.check();
    for (const t of topics) this.kafka.deleteTopic(t);
  }

  async listGroups(): Promise<string[]> {
    this.kafka.check();
    return this.kafka.groupIds();
  }

  async deleteGroups(groupIds: string[]): Promise<void> {
    this.kafka.check();
    for (const g of groupIds) this.kafka.deleteGroup(g);
  }

  async disconnect(): Promise<void> {}
}

export class MemoryConsumer implements ConsumerPort {
  private topics: string[] = [];
  private fromBeginning = true;
  private running = false;
  private loop: Promise<void> | null = null;
  private positions = new Map<string, number>();
  private seenGeneration = -1;
  /** Handler rejections; the record is delivered again. */
  redeliveries = 0;

  constructor(
    private readonly kafka: InMemoryKafka,
    readonly groupId: string,
  ) {}

  async connect(): Promise<void> {
    this.kafka.check();
  }

  async subscribe(topics: string[], fromBeginning: boolean): Promise<void> {
    this.kafka.check();
    this.topics = [...this.topics, ...topics];
    this.fromBeginning = fromBeginning;
  }

  async run(handler: RecordHandler): Promise<void> {
    this.kafka.check();
    this.running = true;
    this.kafka.join(this.groupId, this);
    this.loop = this.consume(handler);
  }

  private startOffset(topic: string, partition: number): number {
    const committed = this.kafka.committedOffset(this.groupId, topic, partition);
    if (committed !== undefined) return committed;
    return this.fromBeginning ? 0 : this.kafka.partitions(topic)[partition]!.length;
  }

  private async consume(handler: RecordHandler): Promise<void> {
    while (this.running) {
      const generation = this.kafka.generation(this.groupId);
      if (generation !== this.seenGeneration) {
        // After a rebalance every member resumes from the committed offsets, like a real group.
        this.positions.clear();
        this.seenGeneration = generation;
      }
      let delivered = false;
      for (const { topic, partition } of this.kafka.assignment(this.groupId, this, this.topics)) {
        if (!this.running || this.kafka.generation(this.groupId) !== this.seenGeneration) break;
        const key = tp(topic, partition);
        const position = this.positions.get(key) ?? this.startOffset(topic, partition);
        this.positions.set(key, position);
        const stored = this.kafka.partitions(topic)[partition]![position];
        if (!stored) continue;
        delivered = true;
        const record: IncomingRecord = { topic, partition, offset: String(position), ...stored, headers: { ...stored.headers } };
        try {
          await handler(record, async () => {});
          if (this.kafka.generation(this.groupId) === this.seenGeneration) this.positions.set(key, position + 1);
        } catch {
          this.redeliveries++;
          await new Promise((r) => setTimeout(r, 10));
        }
      }
      if (!delivered && this.running) await this.kafka.waitForChange(25);
    }
  }

  async commit(topic: string, partition: number, nextOffset: string): Promise<void> {
    this.kafka.commit(this.groupId, topic, partition, Number(nextOffset));
  }

  async disconnect(): Promise<void> {
    if (!this.running) return;
    this.running = false;
    await this.loop;
    this.kafka.leave(this.groupId, this);
  }
}

class MemoryAdmin implements AdminPort {
  constructor(private readonly kafka: InMemoryKafka) {}

  async connect(): Promise<void> {
    this.kafka.check();
  }

  async createTopics(topics: TopicSpec[]): Promise<void> {
    this.kafka.check();
    for (const t of topics) this.kafka.createTopic(t.topic, t.numPartitions);
  }

  async topicOffsets(topic: string): Promise<PartitionOffsets[]> {
    this.kafka.check();
    return this.kafka.partitions(topic).map((log, partition) => ({ partition, low: "0", high: String(log.length) }));
  }

  async groupOffsets(groupId: string, topics: string[]): Promise<CommittedOffset[]> {
    this.kafka.check();
    return topics.flatMap((topic) =>
      this.kafka.partitions(topic).map((_, partition) => ({
        topic,
        partition,
        offset: String(this.kafka.committedOffset(groupId, topic, partition) ?? -1),
      })),
    );
  }

  async listTopics(): Promise<string[]> {
    this.kafka.check();
    return this.kafka.topicNames();
  }

  async deleteTopics(topics: string[]): Promise<void> {
    this.kafka.check();
    for (const t of topics) this.kafka.deleteTopic(t);
  }

  async listGroups(): Promise<string[]> {
    this.kafka.check();
    return this.kafka.groupIds();
  }

  async deleteGroups(groupIds: string[]): Promise<void> {
    this.kafka.check();
    for (const g of groupIds) this.kafka.deleteGroup(g);
  }

  async disconnect(): Promise<void> {}
}
