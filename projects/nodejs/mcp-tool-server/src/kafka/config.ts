// Author: Animesh Kumar Dubey

/** Kafka settings from environment variables. Kafka is off unless KAFKA_ENABLED is true. */
import { readPem } from '../tls.js';

export interface KafkaTopics {
  toolCalls: string;
  alerts: string;
  toolCallsDlq: string;
  incidentCommands: string;
  incidentEvents: string;
  incidentCommandsDlq: string;
}

export const SECURITY_PROTOCOLS = ['PLAINTEXT', 'SSL', 'SASL_PLAINTEXT', 'SASL_SSL'] as const;
export type SecurityProtocol = (typeof SECURITY_PROTOCOLS)[number];
export type SaslMechanism = 'plain' | 'scram-sha-256' | 'scram-sha-512';

export interface KafkaSecurity {
  protocol: SecurityProtocol;
  /** TLS to the brokers (SSL and SASL_SSL). */
  ssl: boolean;
  /** CA bundle (PEM) for the brokers' certificates, from KAFKA_SSL_CA_LOCATION; the system trust store otherwise. */
  ca?: string;
  sasl?: { mechanism: SaslMechanism; username: string; password: string };
}

export interface KafkaSettings {
  enabled: boolean;
  brokers: string[];
  clientId: string;
  security: KafkaSecurity;
  topics: KafkaTopics;
  /** Partitions and replication factor of the topics `create-topics` makes (src/kafka/topics.ts). */
  partitions: number;
  replicationFactor: number;
  /** Tool-call events held in memory while the broker is slow or down; beyond this they are dropped and counted. */
  bufferMax: number;
  batchSize: number;
  /** After this long a send is counted as stalled (the send itself keeps going). */
  sendTimeoutMs: number;
  /** How long create_incident_ticket waits for the broker to acknowledge the command. */
  commandTimeoutMs: number;
  connectionTimeoutMs: number;
  verifierGroup: string;
  workerGroup: string;
  /** Prefix of the per-instance group the server uses to read ticket request outcomes. */
  statusGroupPrefix: string;
}

export const DEFAULT_TOPICS: KafkaTopics = {
  toolCalls: 'mcp.tool-calls',
  alerts: 'mcp.alerts',
  toolCallsDlq: 'mcp.tool-calls.dlq',
  incidentCommands: 'mcp.incident-commands',
  incidentEvents: 'mcp.incident-events',
  incidentCommandsDlq: 'mcp.incident-commands.dlq',
};

function positiveInt(env: NodeJS.ProcessEnv, name: string, fallback: number): number {
  const raw = env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isInteger(value) || value <= 0) throw new Error(`${name} must be a positive integer, got "${raw}"`);
  return value;
}

function flag(env: NodeJS.ProcessEnv, name: string): boolean {
  const raw = (env[name] ?? '').trim().toLowerCase();
  if (raw === '' || raw === 'false' || raw === '0' || raw === 'no') return false;
  if (raw === 'true' || raw === '1' || raw === 'yes') return true;
  throw new Error(`${name} must be true or false, got "${env[name]}"`);
}

const MECHANISMS: Record<string, SaslMechanism> = { PLAIN: 'plain', 'SCRAM-SHA-256': 'scram-sha-256', 'SCRAM-SHA-512': 'scram-sha-512' };

/**
 * KAFKA_SECURITY_PROTOCOL (PLAINTEXT by default), KAFKA_SASL_MECHANISM, KAFKA_SASL_USERNAME,
 * KAFKA_SASL_PASSWORD and KAFKA_SSL_CA_LOCATION. MSK takes SASL_SSL with SCRAM-SHA-512 on 9096 (or SSL
 * on 9094), Event Hubs SASL_SSL with PLAIN on 9093 (user "$ConnectionString", the connection string as
 * password), Google Managed Kafka SASL_SSL with PLAIN (service account email and base64 key).
 * OAUTHBEARER and AWS_MSK_IAM need a token provider kafkajs does not ship, so they are refused here
 * with a message instead of failing at connect time. Error messages never contain the password.
 */
export function parseKafkaSecurity(env: NodeJS.ProcessEnv): KafkaSecurity {
  const protocol = (env.KAFKA_SECURITY_PROTOCOL?.trim() || 'PLAINTEXT').toUpperCase();
  if (!(SECURITY_PROTOCOLS as readonly string[]).includes(protocol)) {
    throw new Error(`KAFKA_SECURITY_PROTOCOL must be one of ${SECURITY_PROTOCOLS.join(', ')}, got "${protocol}"`);
  }
  const p = protocol as SecurityProtocol;
  const ssl = p === 'SSL' || p === 'SASL_SSL';
  const ca = readPem('KAFKA_SSL_CA_LOCATION', env.KAFKA_SSL_CA_LOCATION);
  if (ca && !ssl) throw new Error(`KAFKA_SSL_CA_LOCATION is set but KAFKA_SECURITY_PROTOCOL=${p} does not use TLS`);
  const base: KafkaSecurity = { protocol: p, ssl, ...(ca ? { ca } : {}) };
  if (p === 'PLAINTEXT' || p === 'SSL') return base;
  const mechanismRaw = (env.KAFKA_SASL_MECHANISM?.trim() || 'PLAIN').toUpperCase();
  if (mechanismRaw === 'OAUTHBEARER' || mechanismRaw === 'AWS_MSK_IAM') {
    throw new Error(
      `KAFKA_SASL_MECHANISM=${mechanismRaw} needs a token provider kafkajs does not ship; use SCRAM-SHA-512 (MSK on 9096) or PLAIN (Event Hubs, Google Managed Kafka)`,
    );
  }
  const mechanism = MECHANISMS[mechanismRaw];
  if (!mechanism) throw new Error(`KAFKA_SASL_MECHANISM must be PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512, got "${mechanismRaw}"`);
  const username = env.KAFKA_SASL_USERNAME ?? '';
  const password = env.KAFKA_SASL_PASSWORD ?? '';
  if (!username || !password) throw new Error(`KAFKA_SECURITY_PROTOCOL=${p} needs KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD`);
  return { ...base, sasl: { mechanism, username, password } };
}

export function loadKafkaSettings(env: NodeJS.ProcessEnv = process.env): KafkaSettings {
  const brokers = (env.KAFKA_BOOTSTRAP_SERVERS ?? 'localhost:9092')
    .split(',')
    .map((b) => b.trim())
    .filter(Boolean);
  if (brokers.length === 0) throw new Error('KAFKA_BOOTSTRAP_SERVERS must list at least one broker');
  const t = (name: string, fallback: string) => env[name]?.trim() || fallback;
  return {
    enabled: flag(env, 'KAFKA_ENABLED'),
    brokers,
    clientId: t('KAFKA_CLIENT_ID', 'mcp-tool-server'),
    security: parseKafkaSecurity(env),
    topics: {
      toolCalls: t('KAFKA_TOPIC_TOOL_CALLS', DEFAULT_TOPICS.toolCalls),
      alerts: t('KAFKA_TOPIC_ALERTS', DEFAULT_TOPICS.alerts),
      toolCallsDlq: t('KAFKA_TOPIC_TOOL_CALLS_DLQ', DEFAULT_TOPICS.toolCallsDlq),
      incidentCommands: t('KAFKA_TOPIC_INCIDENT_COMMANDS', DEFAULT_TOPICS.incidentCommands),
      incidentEvents: t('KAFKA_TOPIC_INCIDENT_EVENTS', DEFAULT_TOPICS.incidentEvents),
      incidentCommandsDlq: t('KAFKA_TOPIC_INCIDENT_COMMANDS_DLQ', DEFAULT_TOPICS.incidentCommandsDlq),
    },
    partitions: positiveInt(env, 'KAFKA_PARTITIONS', 3),
    replicationFactor: positiveInt(env, 'KAFKA_REPLICATION_FACTOR', 1),
    bufferMax: positiveInt(env, 'KAFKA_BUFFER_MAX', 10_000),
    batchSize: positiveInt(env, 'KAFKA_BATCH_SIZE', 100),
    sendTimeoutMs: positiveInt(env, 'KAFKA_SEND_TIMEOUT_MS', 10_000),
    commandTimeoutMs: positiveInt(env, 'KAFKA_COMMAND_TIMEOUT_MS', 5_000),
    connectionTimeoutMs: positiveInt(env, 'KAFKA_CONNECTION_TIMEOUT_MS', 3_000),
    verifierGroup: t('KAFKA_VERIFIER_GROUP', 'mcp-audit-verifier'),
    workerGroup: t('KAFKA_TICKET_WORKER_GROUP', 'mcp-ticket-worker'),
    statusGroupPrefix: t('KAFKA_STATUS_GROUP_PREFIX', 'mcp-ticket-status'),
  };
}
