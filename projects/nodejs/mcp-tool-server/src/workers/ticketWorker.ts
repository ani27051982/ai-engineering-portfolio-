/**
 * Ticket worker process: `npm run ticket-worker`.
 * Consumer group mcp-ticket-worker on mcp.incident-commands; outcomes to mcp.incident-events;
 * failed commands to mcp.incident-commands.dlq.
 */
import { SharedProducer } from '../events/publisher.js';
import { FileTicketTracker, TicketWorker } from '../events/ticketWorker.js';
import { loadKafkaSettings } from '../kafka/config.js';
import { createKafkajsClients } from '../kafka/kafkajs.js';
import { Metrics } from '../metrics.js';
import { onShutdown, positiveIntEnv, startOpsServer, startWithRetry } from './opsServer.js';

const settings = loadKafkaSettings();
const clients = await createKafkajsClients(settings);
const metrics = new Metrics();
const producer = new SharedProducer(clients.producer());
const consumer = clients.consumer(settings.workerGroup);
const failServices = new Set((process.env.TICKET_WORKER_FAIL_SERVICES ?? '').split(',').map((s) => s.trim()).filter(Boolean));
const tracker = new FileTicketTracker(process.env.TICKETS_FILE ?? 'data/tickets.jsonl', failServices);
const worker = new TicketWorker({
  consumer,
  producer,
  tracker,
  topics: settings.topics,
  group: settings.workerGroup,
  metrics,
  maxAttempts: positiveIntEnv('TICKET_WORKER_MAX_ATTEMPTS', 4),
  backoffBaseMs: positiveIntEnv('TICKET_WORKER_BACKOFF_MS', 200),
});
metrics.gauge('mcp_ticket_worker_tickets', 'Tickets in the tracker file', () => tracker.size);

let consuming = false;
const port = positiveIntEnv('TICKET_WORKER_PORT', 3002);
const http = startOpsServer(process.env.HOST ?? '127.0.0.1', port, metrics, () => ({
  status: consuming ? 'ok' : 'starting',
  consuming,
  role: 'ticket-worker',
  group: settings.workerGroup,
  topic: settings.topics.incidentCommands,
  tickets: tracker.size,
}));

onShutdown(async () => {
  http.close();
  await consumer.disconnect();
  await producer.disconnect();
});

await startWithRetry('ticket worker', () => worker.start());
consuming = true;
console.log(`ticket worker consuming ${settings.topics.incidentCommands} as ${settings.workerGroup} (brokers=${settings.brokers.join(',')}, metrics on :${port})`);
