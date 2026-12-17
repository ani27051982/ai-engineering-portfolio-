// Builds kafkajs client options with TLS and SASL, and creates any missing
// Kafka topics.
//
// Author: Animesh Kumar Dubey

import type { KafkaConfig } from "kafkajs";
import type { KafkaSettings } from "../config.js";
import { allTopics } from "./schemas.js";

/** kafkajs client options, including TLS and SASL for MSK, Event Hubs and Google Managed Kafka. */
export function kafkaConfig(settings: KafkaSettings): KafkaConfig {
  const { security } = settings;
  return {
    clientId: settings.clientId,
    brokers: settings.bootstrapServers,
    ssl: security.ssl,
    ...(security.sasl ? { sasl: security.sasl as KafkaConfig["sasl"] } : {}),
    connectionTimeout: 5_000,
    requestTimeout: 30_000,
    retry: { retries: 5 },
  };
}

/** Creates any missing topic and waits for partition leaders, so the first send never meets a leaderless partition. */
export async function ensureTopics(settings: KafkaSettings): Promise<string[]> {
  const { Kafka, logLevel } = await import("kafkajs");
  const admin = new Kafka({ ...kafkaConfig(settings), logLevel: logLevel.ERROR }).admin();
  await admin.connect();
  try {
    const existing = new Set(await admin.listTopics());
    const wanted = allTopics(settings.topicPrefix, settings.partitions);
    const missing = wanted.filter((t) => !existing.has(t.topic));
    if (missing.length) {
      await admin.createTopics({
        waitForLeaders: true,
        topics: missing.map((t) => ({ ...t, replicationFactor: settings.replicationFactor })),
      });
    }
    return missing.map((t) => t.topic);
  } finally {
    await admin.disconnect();
  }
}
