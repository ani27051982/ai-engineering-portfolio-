// Author: Animesh Kumar Dubey

/**
 * Adapter from the small client interface in types.ts to kafkajs.
 *
 * kafkajs is imported lazily in createKafkajsClients, so the default (Kafka off) path never loads
 * it. The classes take the library objects as constructor arguments, which is how the unit tests
 * check the mapping (topic, key, value, headers, acks, offsets) with fake library objects.
 */
import type { Consumer, IHeaders, Kafka, KafkaConfig, KafkaMessage, Producer, ProducerConfig, SASLOptions } from 'kafkajs';
import type { KafkaSettings } from './config.js';
import type { ConsumerClient, Headers, IncomingMessage, KafkaClients, OutgoingMessage, ProducerClient } from './types.js';

/** acks=-1 ("all"): the leader answers only after every in-sync replica has the record. */
export const ACKS_ALL = -1;

/**
 * Producer settings. idempotent=true makes the broker de-duplicate retried batches by producer id
 * and sequence number, so a retry after a lost acknowledgement does not write the record twice and
 * does not reorder a partition. kafkajs requires acks=all for it and then retries without limit.
 * One request in flight keeps per-partition order even across retries.
 */
export function producerConfig(createPartitioner?: ProducerConfig['createPartitioner']): ProducerConfig {
  return { idempotent: true, maxInFlightRequests: 1, ...(createPartitioner ? { createPartitioner } : {}) };
}

export function headersToStrings(headers: IHeaders | undefined): Headers {
  const out: Headers = {};
  for (const [k, v] of Object.entries(headers ?? {})) {
    if (v === undefined) continue;
    const first = Array.isArray(v) ? v[0] : v;
    if (first === undefined) continue;
    out[k] = Buffer.isBuffer(first) ? first.toString('utf8') : String(first);
  }
  return out;
}

export function toIncoming(topic: string, partition: number, message: KafkaMessage): IncomingMessage {
  return {
    topic,
    partition,
    offset: message.offset,
    key: message.key ? message.key.toString('utf8') : null,
    value: message.value ? message.value.toString('utf8') : null,
    headers: headersToStrings(message.headers),
  };
}

type ProducerLike = Pick<Producer, 'connect' | 'send' | 'disconnect'>;
type ConsumerLike = Pick<Consumer, 'connect' | 'subscribe' | 'run' | 'commitOffsets' | 'disconnect' | 'on' | 'events'>;

export class KafkajsProducer implements ProducerClient {
  constructor(private readonly producer: ProducerLike) {}

  connect(): Promise<void> {
    return this.producer.connect();
  }

  async send(topic: string, messages: OutgoingMessage[]): Promise<void> {
    await this.producer.send({
      topic,
      acks: ACKS_ALL,
      messages: messages.map((m) => ({ key: m.key, value: m.value, headers: { ...m.headers } })),
    });
  }

  disconnect(): Promise<void> {
    return this.producer.disconnect();
  }
}

export class KafkajsConsumer implements ConsumerClient {
  constructor(private readonly consumer: ConsumerLike) {}

  connect(): Promise<void> {
    return this.consumer.connect();
  }

  subscribe(topics: string[], fromBeginning: boolean): Promise<void> {
    return this.consumer.subscribe({ topics, fromBeginning });
  }

  run(handler: (message: IncomingMessage) => Promise<void>): Promise<void> {
    // autoCommit off: offsets move only when the caller commits after processing succeeds.
    // One message at a time per partition, partitions one after another, so per-key order holds.
    return this.consumer.run({
      autoCommit: false,
      partitionsConsumedConcurrently: 1,
      eachMessage: async ({ topic, partition, message }) => handler(toIncoming(topic, partition, message)),
    });
  }

  commit(topic: string, partition: number, nextOffset: string): Promise<void> {
    return this.consumer.commitOffsets([{ topic, partition, offset: nextOffset }]);
  }

  onLag(listener: (topic: string, partition: number, lag: number) => void): void {
    this.consumer.on(this.consumer.events.END_BATCH_PROCESS, (event) => {
      const { topic, partition, offsetLag } = event.payload;
      listener(topic, partition, Number(offsetLag));
    });
  }

  onStopped(listener: (err: Error) => void): void {
    // kafkajs restarts by itself after an error it can retry. After any other (a rejected password, for
    // example) it only emits this event, and run() may even have resolved.
    this.consumer.on(this.consumer.events.CRASH, ({ payload }) => {
      if (!payload.restart) listener(payload.error);
    });
  }

  disconnect(): Promise<void> {
    return this.consumer.disconnect();
  }
}

/** Wraps an existing kafkajs Kafka instance (or a test double with the same two methods). */
export function kafkajsClients(
  kafka: Pick<Kafka, 'producer' | 'consumer'>,
  createPartitioner?: ProducerConfig['createPartitioner'],
): KafkaClients {
  return {
    producer: () => new KafkajsProducer(kafka.producer(producerConfig(createPartitioner))),
    consumer: (groupId) => new KafkajsConsumer(kafka.consumer({ groupId, sessionTimeout: 30_000, heartbeatInterval: 3_000 })),
  };
}

/**
 * kafkajs client options shared by every producer, consumer and admin client: brokers, TLS (with
 * the KAFKA_SSL_CA_LOCATION bundle when set) and SASL for MSK, Event Hubs and Google Managed Kafka.
 */
export function kafkaConfig(settings: KafkaSettings): KafkaConfig {
  const { security } = settings;
  return {
    clientId: settings.clientId,
    brokers: settings.brokers,
    connectionTimeout: settings.connectionTimeoutMs,
    ssl: security.ssl ? (security.ca ? { ca: [security.ca] } : true) : false,
    ...(security.sasl ? { sasl: { ...security.sasl } as SASLOptions } : {}),
  };
}

/** Loads kafkajs and builds clients for the configured brokers. */
export async function createKafkajsClients(settings: KafkaSettings): Promise<KafkaClients> {
  const { Kafka: KafkaClass, Partitioners, logLevel } = await import('kafkajs');
  const kafka = new KafkaClass({ ...kafkaConfig(settings), logLevel: logLevel.WARN });
  // The Java-compatible murmur2 partitioner: a client id or service name lands on the same
  // partition as it would from a Java producer.
  return kafkajsClients(kafka, Partitioners.DefaultPartitioner);
}
