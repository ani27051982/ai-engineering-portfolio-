// Adapter that implements the Kafka port with kafkajs, plus the client
// configuration from settings.
//
// Author: Animesh Kumar Dubey

import type { Admin, Consumer, ICustomPartitioner, IHeaders, Kafka, KafkaConfig, Producer, SASLOptions } from "kafkajs";
import type { KafkaSettings } from "../../config.js";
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

/** The part of kafkajs' Kafka class this adapter uses; tests pass a fake with the same shape. */
export type KafkaLike = Pick<Kafka, "producer" | "consumer" | "admin">;

export interface KafkaJsOptions {
  producerRetries: number;
  /** kafkajs' DefaultPartitioner: murmur2 like the Java client, so equal keys pick equal partitions across languages. */
  createPartitioner?: ICustomPartitioner;
  sessionTimeoutMs?: number;
  heartbeatIntervalMs?: number;
}

/** kafkajs hands header values over as Buffers (or arrays of them); the transport uses strings. */
export function decodeHeaders(headers: IHeaders | undefined): WireHeaders {
  const out: WireHeaders = {};
  for (const [name, raw] of Object.entries(headers ?? {})) {
    const value = Array.isArray(raw) ? raw[0] : raw;
    if (value !== undefined) out[name] = value.toString();
  }
  return out;
}

class KafkaJsProducer implements ProducerPort {
  constructor(private readonly producer: Producer) {}

  connect(): Promise<void> {
    return this.producer.connect();
  }

  async send(batches: TopicBatch[]): Promise<RecordAck[]> {
    // acks -1 = all in-sync replicas. kafkajs refuses any other value for an idempotent producer.
    const metadata = await this.producer.sendBatch({
      acks: -1,
      topicMessages: batches.map((b) => ({
        topic: b.topic,
        messages: b.messages.map((m) => ({ key: m.key, value: m.value, headers: m.headers })),
      })),
    });
    return metadata.map((m) => ({ topic: m.topicName, partition: m.partition, baseOffset: m.baseOffset ?? m.offset ?? "-1" }));
  }

  disconnect(): Promise<void> {
    return this.producer.disconnect();
  }
}

class KafkaJsConsumer implements ConsumerPort {
  constructor(private readonly consumer: Consumer) {}

  connect(): Promise<void> {
    return this.consumer.connect();
  }

  subscribe(topics: string[], fromBeginning: boolean): Promise<void> {
    return this.consumer.subscribe({ topics, fromBeginning });
  }

  run(handler: RecordHandler): Promise<void> {
    return this.consumer.run({
      // Offsets are committed by the transport, after the handler's SQLite transaction committed.
      autoCommit: false,
      partitionsConsumedConcurrently: 1,
      eachMessage: async ({ topic, partition, message, heartbeat }) => {
        const record: IncomingRecord = {
          topic,
          partition,
          offset: message.offset,
          key: message.key ? message.key.toString() : null,
          value: message.value ? message.value.toString() : null,
          headers: decodeHeaders(message.headers),
          timestamp: message.timestamp,
        };
        await handler(record, heartbeat);
      },
    });
  }

  commit(topic: string, partition: number, nextOffset: string): Promise<void> {
    return this.consumer.commitOffsets([{ topic, partition, offset: nextOffset }]);
  }

  disconnect(): Promise<void> {
    // disconnect() stops the runner (waiting for the record in progress) and leaves the group.
    return this.consumer.disconnect();
  }
}

class KafkaJsAdmin implements AdminPort {
  constructor(private readonly admin: Admin) {}

  connect(): Promise<void> {
    return this.admin.connect();
  }

  async createTopics(topics: TopicSpec[]): Promise<void> {
    const existing = new Set(await this.admin.listTopics());
    const missing = topics.filter((t) => !existing.has(t.topic));
    if (missing.length === 0) return;
    await this.admin.createTopics({ waitForLeaders: true, topics: missing });
  }

  async topicOffsets(topic: string): Promise<PartitionOffsets[]> {
    const offsets = await this.admin.fetchTopicOffsets(topic);
    return offsets.map((o) => ({ partition: o.partition, low: o.low, high: o.high }));
  }

  async groupOffsets(groupId: string, topics: string[]): Promise<CommittedOffset[]> {
    const result = await this.admin.fetchOffsets({ groupId, topics });
    return result.flatMap((t) => t.partitions.map((p) => ({ topic: t.topic, partition: p.partition, offset: p.offset })));
  }

  listTopics(): Promise<string[]> {
    return this.admin.listTopics();
  }

  async deleteTopics(topics: string[]): Promise<void> {
    const existing = new Set(await this.admin.listTopics());
    const present = topics.filter((t) => existing.has(t));
    if (present.length > 0) await this.admin.deleteTopics({ topics: present, timeout: 10_000 });
  }

  async listGroups(): Promise<string[]> {
    const { groups } = await this.admin.listGroups();
    return groups.map((g) => g.groupId);
  }

  async deleteGroups(groupIds: string[]): Promise<void> {
    const known = new Set(await this.listGroups());
    const present = groupIds.filter((g) => known.has(g));
    if (present.length > 0) await this.admin.deleteGroups(present);
  }

  disconnect(): Promise<void> {
    return this.admin.disconnect();
  }
}

/** KafkaPort backed by kafkajs. */
export class KafkaJsClient implements KafkaPort {
  readonly name = "kafkajs";

  constructor(
    private readonly kafka: KafkaLike,
    private readonly options: KafkaJsOptions,
  ) {}

  producer(): ProducerPort {
    return new KafkaJsProducer(
      this.kafka.producer({
        // Broker-side de-duplication of the producer's own retries (producer id + sequence numbers).
        idempotent: true,
        // One request in flight per connection keeps per-partition order even when a send is retried.
        maxInFlightRequests: 1,
        allowAutoTopicCreation: false,
        retry: { retries: this.options.producerRetries },
        createPartitioner: this.options.createPartitioner,
      }),
    );
  }

  consumer(groupId: string): ConsumerPort {
    return new KafkaJsConsumer(
      this.kafka.consumer({
        groupId,
        allowAutoTopicCreation: false,
        sessionTimeout: this.options.sessionTimeoutMs ?? 30_000,
        heartbeatInterval: this.options.heartbeatIntervalMs ?? 3_000,
      }),
    );
  }

  admin(): AdminPort {
    return new KafkaJsAdmin(this.kafka.admin());
  }
}

/**
 * kafkajs client options shared by the producer, every consumer and the admin client: brokers,
 * timeouts, TLS (with the KAFKA_SSL_CA_LOCATION bundle when set) and SASL for MSK, Event Hubs and
 * Google Managed Kafka. The log level is added by createKafkaJsClient.
 */
export function kafkaConfig(settings: KafkaSettings): KafkaConfig {
  const { security } = settings;
  return {
    clientId: settings.clientId,
    brokers: settings.bootstrapServers,
    connectionTimeout: settings.connectionTimeoutMs,
    requestTimeout: settings.requestTimeoutMs,
    ssl: security.ssl ? (security.ca ? { ca: [security.ca] } : true) : false,
    ...(security.sasl ? { sasl: { ...security.sasl } as SASLOptions } : {}),
  };
}

/** Loads kafkajs only when the Kafka transport is used, so the default path never imports it. */
export async function createKafkaJsClient(settings: KafkaSettings): Promise<KafkaJsClient> {
  const mod = await import("kafkajs");
  const kafkajs = (mod as unknown as { default?: typeof mod }).default ?? mod;
  const levels = { nothing: kafkajs.logLevel.NOTHING, error: kafkajs.logLevel.ERROR, warn: kafkajs.logLevel.WARN, info: kafkajs.logLevel.INFO, debug: kafkajs.logLevel.DEBUG };
  const config: KafkaConfig = { ...kafkaConfig(settings), logLevel: levels[settings.logLevel] };
  return new KafkaJsClient(new kafkajs.Kafka(config), {
    producerRetries: settings.producerRetries,
    createPartitioner: kafkajs.Partitioners.DefaultPartitioner,
  });
}
