/** Kafka settings from environment variables. Kafka is off unless KAFKA_ENABLED is true. */

export interface KafkaTopics {
  toolCalls: string;
  alerts: string;
  toolCallsDlq: string;
  incidentCommands: string;
  incidentEvents: string;
  incidentCommandsDlq: string;
}

export interface KafkaSettings {
  enabled: boolean;
  brokers: string[];
  clientId: string;
  topics: KafkaTopics;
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
    topics: {
      toolCalls: t('KAFKA_TOPIC_TOOL_CALLS', DEFAULT_TOPICS.toolCalls),
      alerts: t('KAFKA_TOPIC_ALERTS', DEFAULT_TOPICS.alerts),
      toolCallsDlq: t('KAFKA_TOPIC_TOOL_CALLS_DLQ', DEFAULT_TOPICS.toolCallsDlq),
      incidentCommands: t('KAFKA_TOPIC_INCIDENT_COMMANDS', DEFAULT_TOPICS.incidentCommands),
      incidentEvents: t('KAFKA_TOPIC_INCIDENT_EVENTS', DEFAULT_TOPICS.incidentEvents),
      incidentCommandsDlq: t('KAFKA_TOPIC_INCIDENT_COMMANDS_DLQ', DEFAULT_TOPICS.incidentCommandsDlq),
    },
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
