/** Settings read from environment variables, with defaults that work offline. */
import { loadDatabaseSettings, type DatabaseSettings } from './db/config.js';
import { loadKafkaSettings, type KafkaSettings } from './kafka/config.js';
import { loadRedisSettings, type RedisSettings } from './redis/config.js';

export interface Settings {
  host: string;
  port: number;
  clientsFile: string;
  auditFile: string;
  defaultRateCapacity: number;
  defaultRatePerSecond: number;
  maxOutputBytes: number;
  maxRequestBytes: string;
  /** Kafka is off unless KAFKA_ENABLED=true. */
  kafka: KafkaSettings;
  /** Set when DATABASE_URL is: Postgres becomes the system of record for clients, audit and tickets. */
  database?: DatabaseSettings;
  /** Set when REDIS_URL is: shared rate limits, the client cache and the ticket dedupe keys. */
  redis?: RedisSettings;
}

function intEnv(env: NodeJS.ProcessEnv, name: string, fallback: number): number {
  const raw = env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isFinite(value) || value <= 0) {
    throw new Error(`${name} must be a positive number, got "${raw}"`);
  }
  return value;
}

function optional<K extends string, V>(key: K, value: V | undefined): { [P in K]?: V } {
  return (value === undefined ? {} : { [key]: value }) as { [P in K]?: V };
}

export function loadSettings(env: NodeJS.ProcessEnv = process.env): Settings {
  return {
    host: env.HOST ?? '127.0.0.1',
    port: intEnv(env, 'PORT', 3000),
    clientsFile: env.CLIENTS_FILE ?? 'config/clients.json',
    auditFile: env.AUDIT_LOG_FILE ?? 'data/audit.jsonl',
    defaultRateCapacity: intEnv(env, 'RATE_LIMIT_CAPACITY', 20),
    defaultRatePerSecond: intEnv(env, 'RATE_LIMIT_REFILL_PER_SEC', 2),
    maxOutputBytes: intEnv(env, 'MAX_OUTPUT_BYTES', 32_768),
    maxRequestBytes: env.MAX_REQUEST_BYTES ?? '64kb',
    kafka: loadKafkaSettings(env),
    ...optional('database', loadDatabaseSettings(env)),
    ...optional('redis', loadRedisSettings(env)),
  };
}
