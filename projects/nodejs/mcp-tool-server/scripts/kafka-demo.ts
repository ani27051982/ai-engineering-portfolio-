// Author: Animesh Kumar Dubey

/**
 * Offline walkthrough of the Kafka design on the in-memory broker (no Kafka needed):
 * tool calls -> tool.called events -> verifier (chain check, tamper alert, denial alert, DLQ),
 * and create_incident_ticket -> incident.requested -> ticket worker -> incident.created / DLQ.
 *
 *   npm run kafka-demo
 *
 * Uses the same classes as the real processes; only the Kafka client is the in-memory one.
 */
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createServices } from '../src/app.js';
import { loadClients } from '../src/clients.js';
import { loadSettings } from '../src/config.js';
import { SharedProducer } from '../src/events/publisher.js';
import { FileTicketTracker, TicketWorker } from '../src/events/ticketWorker.js';
import { AuditChainVerifier, AuditVerifierService } from '../src/events/verifier.js';
import { InMemoryKafka } from '../src/kafka/memory.js';
import type { IncomingMessage } from '../src/kafka/types.js';
import { StubClient } from '../src/llm/stub.js';
import { Metrics } from '../src/metrics.js';

// The demo keys from the README; they match config/clients.json.
const READER_KEY = 'mcp_cQO1A3fEcUHZoACpivcYJxbeQAMecaEIedwJg4VeAuc';
const OPS_KEY = 'mcp_nRYh79y58_HVsxrxU8_4cVN1IW_h2zPerR3VJYQlgFA';

const dir = mkdtempSync(join(tmpdir(), 'mcp-kafka-demo-'));
const kafka = new InMemoryKafka(3);
const settings = loadSettings({ KAFKA_ENABLED: 'true', AUDIT_LOG_FILE: join(dir, 'audit.jsonl') });
const services = createServices(settings, {
  clients: loadClients('config/clients.json'),
  llm: new StubClient(),
  kafkaClients: kafka,
  kafkaStatusGroup: 'mcp-ticket-status-demo',
});
const { gateway, registry, kafka: runtime } = services;
if (!runtime) throw new Error('Kafka runtime missing');
runtime.start();
const topics = settings.kafka.topics;
const reader = registry!.authenticate(READER_KEY)!;
const ops = registry!.authenticate(OPS_KEY)!;

const show = (title: string, m: IncomingMessage) => {
  console.log(`\n--- ${title}`);
  console.log(`topic=${m.topic} partition=${m.partition} offset=${m.offset} key=${m.key}`);
  console.log(`headers=${JSON.stringify(m.headers)}`);
  let body: string;
  try {
    body = JSON.stringify(JSON.parse(m.value ?? 'null'), null, 2);
  } catch {
    body = `${m.value} (raw value, not JSON)`;
  }
  console.log(body);
};
const text = (r: { content: unknown }) => (r.content as { text: string }[])[0]!.text;

// 1. Tool calls: every audit entry becomes a tool.called event keyed by client id.
await gateway.call(reader, 'demo', 'get_service_status', { service: 'billing-worker' });
await gateway.call(reader, 'demo', 'search_runbooks', { query: 'latency rollback', limit: 2 });
await gateway.call(ops, 'demo', 'query_metrics', { service: 'route-planner', metric: 'latency_p95_ms' });
await runtime.publisher.flush(1000);
show('tool.called (first event)', kafka.messages(topics.toolCalls)[0]!);

// 2. The verifier reads the topic, checks each client's chain, counts usage.
const vMetrics = new Metrics();
const verifier = new AuditChainVerifier({ denialThreshold: 5, denialWindowMs: 60_000 });
const vService = new AuditVerifierService({
  consumer: kafka.consumer('mcp-audit-verifier'),
  producer: new SharedProducer(kafka.producer()),
  topics,
  group: 'mcp-audit-verifier',
  metrics: vMetrics,
  verifier,
});
await vService.start();
await kafka.drainAll();
console.log('\n--- verifier after 3 calls');
console.log(JSON.stringify(verifier.snapshot().usage));

// 3. Repeated denials: the read-only client tries the write tool five times.
for (let i = 0; i < 5; i += 1) {
  await gateway.call(reader, 'demo', 'create_incident_ticket', {
    service: 'billing-worker',
    severity: 'sev3',
    title: 'Invoice queue backlog',
    reporter_email: 'oncall@tidewell.example',
  });
}
await runtime.publisher.flush(1000);
await kafka.drainAll();
show('audit.alert (repeated denials)', kafka.messages(topics.alerts).at(-1)!);

// 4. Tampering: rewrite a denial as a success in the topic; a fresh verifier group catches it.
const target = kafka.messages(topics.toolCalls).find((m) => m.value?.includes('"outcome":"denied"'))!;
kafka.overwrite(target.topic, target.partition, Number(target.offset), target.value!.replace('"outcome":"denied"', '"outcome":"ok"'));
const audit2 = new AuditVerifierService({
  consumer: kafka.consumer('mcp-audit-verifier-recheck'),
  producer: new SharedProducer(kafka.producer()),
  topics,
  group: 'mcp-audit-verifier-recheck',
  metrics: new Metrics(),
  verifier: new AuditChainVerifier({ denialThreshold: 100, denialWindowMs: 60_000 }),
});
await audit2.start();
await kafka.drainAll();
show('audit.alert (tampered event)', kafka.messages(topics.alerts).find((m) => m.value?.includes('hash_mismatch'))!);

// 5. A poison message goes to the dead-letter topic with where it came from and why.
kafka.append(topics.toolCalls, { key: 'ops-assistant', value: '{not json', headers: {} });
await kafka.drainAll();
show('mcp.tool-calls.dlq', kafka.messages(topics.toolCallsDlq)[0]!);

// 6. Async ticket: the write tool queues a command; the worker creates the ticket.
const tracker = new FileTicketTracker(join(dir, 'tickets.jsonl'), new Set(['route-planner']));
const worker = new TicketWorker({
  consumer: kafka.consumer('mcp-ticket-worker'),
  producer: new SharedProducer(kafka.producer()),
  tracker,
  topics,
  group: 'mcp-ticket-worker',
  metrics: new Metrics(),
  maxAttempts: 3,
  backoffBaseMs: 20,
});
await worker.start();
const queued = await gateway.call(ops, 'demo', 'create_incident_ticket', {
  service: 'billing-worker',
  severity: 'sev3',
  title: 'Invoice queue backlog',
  reporter_email: 'oncall@tidewell.example',
  dry_run: false,
});
console.log('\n--- create_incident_ticket (dry_run false)');
console.log(text(queued));
const requestId = (JSON.parse(text(queued)) as { request_id: string }).request_id;
show('incident.requested', kafka.messages(topics.incidentCommands)[0]!);
console.log('\n--- get_ticket_request before the worker ran');
console.log(text(await gateway.call(ops, 'demo', 'get_ticket_request', { request_id: requestId })));
await kafka.drainAll();
show('incident.created', kafka.messages(topics.incidentEvents)[0]!);
console.log('\n--- get_ticket_request after the worker ran');
console.log(text(await gateway.call(ops, 'demo', 'get_ticket_request', { request_id: requestId })));

// 7. The tracker rejects route-planner tickets (fault injection): retries, DLQ, incident.failed.
const failing = await gateway.call(ops, 'demo', 'create_incident_ticket', {
  service: 'route-planner',
  severity: 'sev2',
  title: 'Quote latency above SLO',
  reporter_email: 'oncall@tidewell.example',
  dry_run: false,
});
const failingId = (JSON.parse(text(failing)) as { request_id: string }).request_id;
await kafka.drainAll();
show('mcp.incident-commands.dlq', kafka.messages(topics.incidentCommandsDlq)[0]!);
console.log('\n--- get_ticket_request for the failed request');
console.log(text(await gateway.call(ops, 'demo', 'get_ticket_request', { request_id: failingId })));

await runtime.publisher.flush(1000);
await kafka.drainAll();
console.log('\n--- server /metrics (kafka lines)');
console.log(services.metrics.render().split('\n').filter((l) => /^mcp_(kafka|ticket)/.test(l)).join('\n'));
console.log('\n--- verifier /metrics (excerpt)');
console.log(vMetrics.render().split('\n').filter((l) => /^mcp_verifier/.test(l)).join('\n'));
console.log(`\naudit file entries: ${services.audit.entries}; tool.called events on the topic: ${kafka.messages(topics.toolCalls).length - 1} (+1 poison record)`);
await runtime.close(1000);
