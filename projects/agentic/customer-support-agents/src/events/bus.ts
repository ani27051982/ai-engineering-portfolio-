// Author: Animesh Kumar Dubey

/** Publishing events: to Kafka with KAFKA_BOOTSTRAP_SERVERS, otherwise kept in memory (tests, offline runs). */
import type { Producer } from "kafkajs";
import type { KafkaSettings } from "../config.js";
import { EVENT_SCHEMAS, topicName, type TopicName } from "./schemas.js";
import { kafkaConfig } from "./kafka.js";

export interface PublishedEvent {
  topic: string;
  key: string;
  value: Record<string, unknown>;
  headers: Record<string, string>;
}

export interface EventBus {
  readonly kind: "memory" | "kafka";
  publish(name: TopicName, key: string, value: Record<string, unknown>, correlationId?: string): Promise<void>;
  close(): Promise<void>;
}

/** Validates against the topic's schema, so an invalid event never leaves the process. */
export function prepare(
  prefix: string,
  name: TopicName,
  key: string,
  value: Record<string, unknown>,
  correlationId?: string,
): PublishedEvent {
  const parsed = EVENT_SCHEMAS[name].parse(value) as Record<string, unknown>;
  return {
    topic: topicName(prefix, name),
    key,
    value: parsed,
    headers: {
      "event-type": String(parsed.event_type),
      "schema-version": "1",
      "content-type": "application/json",
      producer: "customer-support-agents",
      ...(correlationId ? { "correlation-id": correlationId } : {}),
    },
  };
}

export class MemoryBus implements EventBus {
  readonly kind = "memory" as const;
  readonly published: PublishedEvent[] = [];
  constructor(private readonly prefix = "support.") {}
  async publish(name: TopicName, key: string, value: Record<string, unknown>, correlationId?: string): Promise<void> {
    this.published.push(prepare(this.prefix, name, key, value, correlationId));
  }
  async close(): Promise<void> {}
}

export class KafkaBus implements EventBus {
  readonly kind = "kafka" as const;
  private constructor(
    private readonly producer: Producer,
    private readonly prefix: string,
  ) {}

  static async connect(settings: KafkaSettings): Promise<KafkaBus> {
    const { Kafka, logLevel, Partitioners } = await import("kafkajs");
    const kafka = new Kafka({ ...kafkaConfig(settings), logLevel: logLevel.ERROR });
    // Idempotent producer: the broker drops duplicates of a retried send; acks=all is implied.
    const producer = kafka.producer({
      idempotent: true,
      maxInFlightRequests: 1,
      allowAutoTopicCreation: false,
      createPartitioner: Partitioners.DefaultPartitioner,
    });
    await producer.connect();
    return new KafkaBus(producer, settings.topicPrefix);
  }

  async publish(name: TopicName, key: string, value: Record<string, unknown>, correlationId?: string): Promise<void> {
    const e = prepare(this.prefix, name, key, value, correlationId);
    await this.producer.send({
      topic: e.topic,
      acks: -1,
      messages: [{ key: e.key, value: JSON.stringify(e.value), headers: e.headers }],
    });
  }

  async close(): Promise<void> {
    await this.producer.disconnect();
  }
}
