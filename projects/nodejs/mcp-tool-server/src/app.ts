// Author: Animesh Kumar Dubey

/** Wires settings, client registry, rate limiter, audit log, LLM and gateway into one object. */
import { AuditLog, type AuditStore } from './audit.js';
import { ClientRegistry, loadClients, type Authenticator, type ClientConfig } from './clients.js';
import type { Settings } from './config.js';
import { createKafkaRuntime, type KafkaRuntime } from './events/runtime.js';
import type { KafkaClients } from './kafka/types.js';
import { ToolGateway } from './gateway.js';
import { createLlmClient, type LlmClient } from './llm/adapter.js';
import { Metrics } from './metrics.js';
import { RateLimiter, type Clock, type RateLimit } from './rateLimit.js';
import { ALL_TOOLS, KAFKA_TOOLS } from './tools/index.js';
import { TicketStore, type TicketSink } from './tools/tickets.js';

export interface Services {
  settings: Settings;
  /** How API keys are checked: the clients file, or Postgres with a Redis cache. */
  auth: Authenticator;
  /** The clients file registry (file mode only). */
  registry?: ClientRegistry;
  audit: AuditStore;
  /** The JSON Lines audit log (file mode only). */
  auditLog?: AuditLog;
  limiter: RateLimit;
  metrics: Metrics;
  llm: LlmClient;
  tickets: TicketSink;
  gateway: ToolGateway;
  /** Present when settings.kafka.enabled. */
  kafka?: KafkaRuntime;
  /** Extra /health fields from the platform stores (Postgres, Redis). */
  storeHealth?: () => Promise<Record<string, unknown>>;
  /** Closes what the services own besides Kafka: the Postgres pool and the Redis connection. */
  closeStores(): Promise<void>;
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
  /** Platform stores (src/platform.ts): replace the file and memory defaults. */
  metrics?: Metrics;
  auth?: Authenticator;
  audit?: AuditStore;
  limiter?: RateLimit;
  tickets?: TicketSink;
  storeHealth?: () => Promise<Record<string, unknown>>;
  closeStores?: () => Promise<void>;
}

export function createServices(settings: Settings, overrides: ServiceOverrides = {}): Services {
  const registry = overrides.auth ? undefined : new ClientRegistry(overrides.clients ?? loadClients(settings.clientsFile));
  const auth: Authenticator = overrides.auth ?? registry!;
  const auditLog = overrides.audit ? undefined : new AuditLog(settings.auditFile);
  const audit: AuditStore = overrides.audit ?? auditLog!;
  const metrics = overrides.metrics ?? new Metrics();
  const llm = overrides.llm ?? createLlmClient(overrides.env ?? process.env);
  const tickets: TicketSink = overrides.tickets ?? new TicketStore();
  const limiter =
    overrides.limiter ??
    new RateLimiter({ capacity: settings.defaultRateCapacity, refillPerSecond: settings.defaultRatePerSecond }, overrides.clock);
  let kafka: KafkaRuntime | undefined;
  if (settings.kafka.enabled) {
    if (!overrides.kafkaClients) throw new Error('KAFKA_ENABLED is true but no Kafka clients were created');
    kafka = createKafkaRuntime(overrides.kafkaClients, settings.kafka, metrics, {
      ...(overrides.kafkaStatusGroup ? { statusGroup: overrides.kafkaStatusGroup } : {}),
      ...(tickets.findRequest ? { findRequest: (id) => tickets.findRequest!(id) } : {}),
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
  metrics.gauge(
    'mcp_audit_entries',
    audit.backend === 'file' ? 'Entries in the audit log' : 'Audit chain length as of the last entry this replica wrote or read',
    () => audit.entries,
  );
  return {
    settings,
    auth,
    ...(registry ? { registry } : {}),
    audit,
    ...(auditLog ? { auditLog } : {}),
    limiter,
    metrics,
    llm,
    tickets,
    gateway,
    ...(kafka ? { kafka } : {}),
    ...(overrides.storeHealth ? { storeHealth: overrides.storeHealth } : {}),
    closeStores: overrides.closeStores ?? (async () => undefined),
  };
}
