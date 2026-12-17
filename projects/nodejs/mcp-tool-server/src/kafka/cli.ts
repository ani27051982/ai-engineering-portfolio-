// Author: Animesh Kumar Dubey

/**
 * Kafka commands (KAFKA_BOOTSTRAP_SERVERS and the KAFKA_SECURITY_PROTOCOL / KAFKA_SASL_* settings):
 *
 *   npm run kafka:topics                create the six topics that do not exist yet
 *
 * In the container image: node dist/src/kafka/cli.js create-topics
 * Exit codes: 0 done, 1 failed, 2 usage error.
 */
import { loadKafkaSettings } from './config.js';
import { ensureTopics, topicSpecs } from './topics.js';

async function main(command: string | undefined): Promise<number> {
  if (command !== 'create-topics') {
    console.error('usage: cli.js create-topics');
    return 2;
  }
  const settings = loadKafkaSettings();
  const created = await ensureTopics(settings);
  const all = topicSpecs(settings).map((t) => t.topic);
  console.log(
    `${settings.security.protocol} ${settings.brokers.join(',')}: created ${created.length} of ${all.length} topics` +
      ` (${settings.partitions} partitions, replication factor ${settings.replicationFactor})${created.length ? `: ${created.join(', ')}` : ''}`,
  );
  return 0;
}

process.exitCode = await main(process.argv[2]).catch((err: unknown) => {
  console.error(err instanceof Error ? err.message : String(err));
  return 1;
});
