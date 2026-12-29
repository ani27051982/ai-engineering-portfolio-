// Author: Animesh Kumar Dubey

/**
 * Ticket worker process: `npm run ticket-worker`.
 * Consumer group mcp-ticket-worker on mcp.incident-commands; outcomes to mcp.incident-events;
 * failed commands to mcp.incident-commands.dlq.
 * With DATABASE_URL the tickets go to Postgres (incident_tickets, ticket_requests); with REDIS_URL
 * handled request ids are also remembered in Redis as a fast path in front of the unique constraint.
 */
import { loadDatabaseSettings } from '../db/config.js';
import { migrate } from '../db/migrate.js';
import { createPool } from '../db/pool.js';
import { PgTicketTracker } from '../db/tickets.js';
import { SharedProducer } from '../events/publisher.js';
import { FileTicketTracker, TicketWorker, type TicketTracker } from '../events/ticketWorker.js';
import { loadKafkaSettings } from '../kafka/config.js';
import { connectRedis, createRedis } from '../redis/client.js';
import { loadRedisSettings } from '../redis/config.js';
import { RedisRequestDedupe } from '../redis/dedupe.js';
import { createKafkajsClients } from '../kafka/kafkajs.js';
import { Metrics } from '../metrics.js';
import { exitWhenStopped, onShutdown, positiveIntEnv, startOpsServer, startWithRetry } from './opsServer.js';

const settings = loadKafkaSettings();
const clients = await createKafkajsClients(settings);
const metrics = new Metrics();
const producer = new SharedProducer(clients.producer());
const consumer = clients.consumer(settings.workerGroup);
const failServices = new Set((process.env.TICKET_WORKER_FAIL_SERVICES ?? '').split(',').map((s) => s.trim()).filter(Boolean));
const db = loadDatabaseSettings();
const redisSettings = loadRedisSettings();
if (db?.migrateOnStart) await migrate(db);
const pool = db ? createPool(db) : undefined;
const pgTracker = pool ? new PgTicketTracker(pool, failServices) : undefined;
const fileTracker = pgTracker ? undefined : new FileTicketTracker(process.env.TICKETS_FILE ?? 'data/tickets.jsonl', failServices);
const tracker: TicketTracker = pgTracker ?? fileTracker!;
const redis = redisSettings ? createRedis(redisSettings) : undefined;
if (redis) await connectRedis(redis);
const dedupe = redis && redisSettings ? new RedisRequestDedupe(redis, redisSettings.keyPrefix, redisSettings.ticketDedupeTtlSeconds) : undefined;
let ticketCount = fileTracker?.size ?? 0;
const worker = new TicketWorker({
  consumer,
  producer,
  tracker,
  topics: settings.topics,
  group: settings.workerGroup,
  metrics,
  onStopped: exitWhenStopped('ticket worker'),
  maxAttempts: positiveIntEnv('TICKET_WORKER_MAX_ATTEMPTS', 4),
  backoffBaseMs: positiveIntEnv('TICKET_WORKER_BACKOFF_MS', 200),
  ...(dedupe ? { dedupe } : {}),
});
// The Postgres count is refreshed in the background, so a scrape never waits on the database.
const refreshCount = (): void => {
  if (fileTracker) ticketCount = fileTracker.size;
  else void pgTracker?.count().then((n) => (ticketCount = n), () => undefined);
};
setInterval(refreshCount, 15_000).unref();
refreshCount();
metrics.gauge('mcp_ticket_worker_tickets', 'Tickets in the tracker (file or Postgres)', () => ticketCount);

let consuming = false;
const port = positiveIntEnv('TICKET_WORKER_PORT', 3002);
const http = startOpsServer(process.env.HOST ?? '127.0.0.1', port, metrics, () => ({
  status: consuming ? 'ok' : 'starting',
  consuming,
  role: 'ticket-worker',
  group: settings.workerGroup,
  topic: settings.topics.incidentCommands,
  tracker: pgTracker ? 'postgres' : 'file',
  dedupe: redis ? `redis (${redis.status})` : 'none',
  tickets: ticketCount,
}));

onShutdown(async () => {
  http.close();
  await consumer.disconnect();
  await producer.disconnect();
  redis?.disconnect();
  await pool?.end();
});

await startWithRetry('ticket worker', () => worker.start());
consuming = true;
console.log(`ticket worker consuming ${settings.topics.incidentCommands} as ${settings.workerGroup} (brokers=${settings.brokers.join(',')}, metrics on :${port})`);
