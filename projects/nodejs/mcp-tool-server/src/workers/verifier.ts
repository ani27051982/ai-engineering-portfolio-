/**
 * Audit verifier process: `npm run verifier`.
 * Consumer group mcp-audit-verifier on mcp.tool-calls; alerts to mcp.alerts; bad records to mcp.tool-calls.dlq.
 */
import { AuditChainVerifier, AuditVerifierService } from '../events/verifier.js';
import { SharedProducer } from '../events/publisher.js';
import { loadKafkaSettings } from '../kafka/config.js';
import { createKafkajsClients } from '../kafka/kafkajs.js';
import { Metrics } from '../metrics.js';
import { onShutdown, positiveIntEnv, startOpsServer, startWithRetry } from './opsServer.js';

const settings = loadKafkaSettings();
const clients = await createKafkajsClients(settings);
const metrics = new Metrics();
const producer = new SharedProducer(clients.producer());
const consumer = clients.consumer(settings.verifierGroup);
const verifier = new AuditChainVerifier({
  denialThreshold: positiveIntEnv('VERIFIER_DENIAL_THRESHOLD', 5),
  denialWindowMs: positiveIntEnv('VERIFIER_DENIAL_WINDOW_SECONDS', 60) * 1000,
});
const stateFile = process.env.VERIFIER_STATE_FILE || undefined;
const service = new AuditVerifierService({
  consumer,
  producer,
  topics: settings.topics,
  group: settings.verifierGroup,
  metrics,
  verifier,
  ...(stateFile ? { stateFile } : {}),
});

let consuming = false;
const port = positiveIntEnv('VERIFIER_PORT', 3001);
const http = startOpsServer(process.env.HOST ?? '127.0.0.1', port, metrics, () => ({
  status: consuming ? 'ok' : 'starting',
  consuming,
  role: 'audit-verifier',
  group: settings.verifierGroup,
  topic: settings.topics.toolCalls,
  clients: verifier.snapshot().usage,
}));

onShutdown(async () => {
  http.close();
  // disconnect() waits for the message in progress; its offset was committed after processing.
  await consumer.disconnect();
  await producer.disconnect();
});

await startWithRetry('audit verifier', () => service.start());
consuming = true;
console.log(`audit verifier consuming ${settings.topics.toolCalls} as ${settings.verifierGroup} (brokers=${settings.brokers.join(',')}, metrics on :${port})`);
