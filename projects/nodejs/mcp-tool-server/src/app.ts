/** Wires settings, client registry, rate limiter, audit log, LLM and gateway into one object. */
import { AuditLog } from './audit.js';
import { ClientRegistry, loadClients, type ClientConfig } from './clients.js';
import type { Settings } from './config.js';
import { createKafkaRuntime, type KafkaRuntime } from './events/runtime.js';
import type { KafkaClients } from './kafka/types.js';
import { ToolGateway } from './gateway.js';
import { createLlmClient, type LlmClient } from './llm/adapter.js';
import { Metrics } from './metrics.js';
import { RateLimiter, type Clock } from './rateLimit.js';
import { ALL_TOOLS, KAFKA_TOOLS } from './tools/index.js';
import { TicketStore } from './tools/tickets.js';

export interface Services {
  settings: Settings;
  registry: ClientRegistry;
  audit: AuditLog;
  metrics: Metrics;
  llm: LlmClient;
  tickets: TicketStore;
  gateway: ToolGateway;
  /** Present when settings.kafka.enabled. */
  kafka?: KafkaRuntime;
}

export interface ServiceOverrides {
  clients?: ClientConfig[];
  llm?: LlmClient;
  clock?: Clock;
  env?: NodeJS.ProcessEnv;
  /** Kafka clients to use in Kafka mode: kafkajs in production, the in-memory broker in tests. */
  kafkaClients?: KafkaClients;
  /** Fixed consumer group for the ticket status read model (tests). */
  kafkaStatusGroup?: string;
}

export function createServices(settings: Settings, overrides: ServiceOverrides = {}): Services {
  const registry = new ClientRegistry(overrides.clients ?? loadClients(settings.clientsFile));
  const audit = new AuditLog(settings.auditFile);
  const metrics = new Metrics();
  const llm = overrides.llm ?? createLlmClient(overrides.env ?? process.env);
  const tickets = new TicketStore();
  const limiter = new RateLimiter(
    { capacity: settings.defaultRateCapacity, refillPerSecond: settings.defaultRatePerSecond },
    overrides.clock,
  );
  let kafka: KafkaRuntime | undefined;
  if (settings.kafka.enabled) {
    if (!overrides.kafkaClients) throw new Error('KAFKA_ENABLED is true but no Kafka clients were created');
    kafka = createKafkaRuntime(overrides.kafkaClients, settings.kafka, metrics, {
      ...(overrides.kafkaStatusGroup ? { statusGroup: overrides.kafkaStatusGroup } : {}),
    });
  }
  const gateway = new ToolGateway({
    tools: kafka ? KAFKA_TOOLS : ALL_TOOLS,
    limiter,
    audit,
    metrics,
    llm,
    tickets,
    maxOutputBytes: settings.maxOutputBytes,
    ...(kafka ? { toolCalls: kafka.toolCalls, incidents: kafka.incidents } : {}),
  });
  metrics.gauge('mcp_audit_entries', 'Entries in the audit log', () => audit.entries);
  return { settings, registry, audit, metrics, llm, tickets, gateway, ...(kafka ? { kafka } : {}) };
}
