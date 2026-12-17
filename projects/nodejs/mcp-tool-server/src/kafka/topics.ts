// Author: Animesh Kumar Dubey

/**
 * Topic creation for brokers that do not create topics on first use (MSK, Event Hubs without
 * auto-create, Google Managed Kafka). Run once per deployment by the cloud overlays' kafka-topics
 * Job (node dist/src/kafka/cli.js create-topics); the local overlay keeps its kafka-topics.sh Job.
 */
import type { Admin } from 'kafkajs';
import type { KafkaSettings } from './config.js';
import { kafkaConfig } from './kafkajs.js';

export interface TopicSpec {
  topic: string;
  numPartitions: number;
  replicationFactor: number;
}

type AdminLike = Pick<Admin, 'connect' | 'listTopics' | 'createTopics' | 'disconnect'>;

/** The six topics with KAFKA_PARTITIONS partitions and KAFKA_REPLICATION_FACTOR replicas each. */
export function topicSpecs(settings: KafkaSettings): TopicSpec[] {
  return [...new Set(Object.values(settings.topics))].map((topic) => ({
    topic,
    numPartitions: settings.partitions,
    replicationFactor: settings.replicationFactor,
  }));
}

/**
 * Creates the topics that do not exist yet and waits for their partition leaders, so the first send
 * does not meet a leaderless partition. Returns the names it created; existing topics are left as they are.
 */
export async function ensureTopics(settings: KafkaSettings, admin?: AdminLike): Promise<string[]> {
  let client = admin;
  if (!client) {
    const { Kafka, logLevel } = await import('kafkajs');
    client = new Kafka({ ...kafkaConfig(settings), logLevel: logLevel.ERROR }).admin();
  }
  await client.connect();
  try {
    const existing = new Set(await client.listTopics());
    const missing = topicSpecs(settings).filter((t) => !existing.has(t.topic));
    if (missing.length > 0) await client.createTopics({ waitForLeaders: true, topics: missing });
    return missing.map((t) => t.topic);
  } finally {
    await client.disconnect();
  }
}
