// Author: Animesh Kumar Dubey

/**
 * Settings read from environment variables. Every value has a default, so the project runs offline
 * with in-memory stores and the deterministic stand-in model.
 */
import type { ConnectionOptions } from "node:tls";

export type ProviderName = "standin" | "reckless" | "openai" | "anthropic";
export type IngestMode = "sync" | "kafka";
export type Tier = "standard" | "plus" | "vip";

export interface KafkaSecurity {
  protocol: "PLAINTEXT" | "SSL" | "SASL_PLAINTEXT" | "SASL_SSL";
  ssl: boolean;
  sasl?: { mechanism: "plain" | "scram-sha-256" | "scram-sha-512"; username: string; password: string };
}

export interface KafkaSettings {
  bootstrapServers: string[];
  clientId: string;
  /** Prepended to every topic name: support.message.received and so on. */
  topicPrefix: string;
  group: string;
  partitions: number;
  replicationFactor: number;
  createTopics: boolean;
  maxAttempts: number;
  retryBackoffMs: number;
  retryBackoffMaxMs: number;
  security: KafkaSecurity;
}

export interface PolicySettings {
  /** Largest refund an agent may issue without a human approval, per customer tier. */
  refundCapCents: Record<Tier, number>;
  /** Largest store credit an agent may apply without a human approval, per customer tier. */
  creditCapCents: Record<Tier, number>;
  /** Goodwill and service-failure money per customer in 30 days; above this it is refused, never queued. */
  goodwillMaxCents: number;
  maxActionsPerConversation: number;
  maxVerificationAttempts: number;
  /** Wrong identity answers for one email address in a day, over all conversations. */
  maxVerificationFailuresPerDay: number;
}

export interface BudgetSettings {
  maxStepsPerTurn: number;
  maxToolCallsPerTurn: number;
  maxTokensPerTurn: number;
}

export interface LlmSettings {
  provider: ProviderName;
  openaiApiKey?: string;
  openaiModel: string;
  openaiBaseUrl: string;
  anthropicApiKey?: string;
  anthropicModel: string;
  anthropicBaseUrl: string;
  timeoutMs: number;
  maxRetries: number;
  embeddingsProvider: "hashing" | "openai";
  embeddingsModel: string;
}

export interface Settings {
  port: number;
  host: string;
  databaseUrl?: string;
  databaseCaCert?: string;
  dbPoolMax: number;
  dbMigrate: boolean;
  redisUrl?: string;
  redisKeyPrefix: string;
  redisCaCert?: string;
  kafka: KafkaSettings;
  ingestMode: IngestMode;
  llm: LlmSettings;
  budgets: BudgetSettings;
  policy: PolicySettings;
  messagesPerMinute: number;
  consoleApiKeys: string[];
  /** The store's business date. The synthetic orders are dated relative to it, so return windows are stable. */
  businessDate: string;
  streamTokenDelayMs: number;
  corsOrigin?: string;
  workerHeartbeatFile?: string;
  logLevel: "debug" | "info" | "warn" | "error" | "silent";
}

type Env = Record<string, string | undefined>;

function num(env: Env, key: string, fallback: number): number {
  const raw = env[key];
  if (raw === undefined || raw.trim() === "") return fallback;
  const value = Number(raw);
  if (!Number.isFinite(value)) throw new Error(`${key} must be a number, got "${raw}"`);
  return value;
}

function bool(env: Env, key: string, fallback: boolean): boolean {
  const raw = env[key]?.trim().toLowerCase();
  if (raw === undefined || raw === "") return fallback;
  if (["1", "true", "yes", "on"].includes(raw)) return true;
  if (["0", "false", "no", "off"].includes(raw)) return false;
  throw new Error(`${key} must be true or false, got "${raw}"`);
}

function list(raw: string | undefined): string[] {
  return (raw ?? "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
}

/** LLM_PROVIDER wins; otherwise Anthropic when its key is set, then OpenAI, then the offline stand-in. */
export function selectProvider(env: Env): ProviderName {
  const explicit = env.LLM_PROVIDER?.trim().toLowerCase();
  if (explicit) {
    if (explicit === "standin" || explicit === "reckless" || explicit === "openai" || explicit === "anthropic") {
      return explicit;
    }
    throw new Error(`LLM_PROVIDER must be standin, reckless, openai or anthropic, got "${explicit}"`);
  }
  if (env.ANTHROPIC_API_KEY) return "anthropic";
  if (env.OPENAI_API_KEY) return "openai";
  return "standin";
}

const PROTOCOLS = ["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"] as const;
const MECHANISMS = { PLAIN: "plain", "SCRAM-SHA-256": "scram-sha-256", "SCRAM-SHA-512": "scram-sha-512" } as const;

/**
 * KAFKA_SECURITY_PROTOCOL and KAFKA_SASL_*: PLAINTEXT locally, SSL for MSK on 9094, SASL_SSL with
 * SCRAM for MSK on 9096, SASL_SSL with PLAIN for Event Hubs (user "$ConnectionString") and for Google
 * Managed Kafka (service account email and key). OAUTHBEARER needs a token provider this client does
 * not ship, so it is refused with a clear message instead of failing at connect time.
 */
export function parseKafkaSecurity(env: Env): KafkaSecurity {
  const protocol = (env.KAFKA_SECURITY_PROTOCOL ?? "PLAINTEXT").trim().toUpperCase();
  if (!(PROTOCOLS as readonly string[]).includes(protocol)) {
    throw new Error(`KAFKA_SECURITY_PROTOCOL must be one of ${PROTOCOLS.join(", ")}, got "${protocol}"`);
  }
  const p = protocol as KafkaSecurity["protocol"];
  const ssl = p === "SSL" || p === "SASL_SSL";
  if (p === "PLAINTEXT" || p === "SSL") return { protocol: p, ssl };
  const mechanismRaw = (env.KAFKA_SASL_MECHANISM ?? "PLAIN").trim().toUpperCase();
  if (mechanismRaw === "OAUTHBEARER" || mechanismRaw === "AWS_MSK_IAM") {
    throw new Error(
      `KAFKA_SASL_MECHANISM=${mechanismRaw} needs a token provider this client does not ship; use SCRAM-SHA-512 (MSK) or PLAIN (Event Hubs, Google Managed Kafka)`,
    );
  }
  const mechanism = MECHANISMS[mechanismRaw as keyof typeof MECHANISMS];
  if (!mechanism) {
    throw new Error(`KAFKA_SASL_MECHANISM must be PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512, got "${mechanismRaw}"`);
  }
  const username = env.KAFKA_SASL_USERNAME ?? "";
  const password = env.KAFKA_SASL_PASSWORD ?? "";
  if (!username || !password) {
    throw new Error(`KAFKA_SECURITY_PROTOCOL=${p} needs KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD`);
  }
  return { protocol: p, ssl, sasl: { mechanism, username, password } };
}

export function loadKafkaSettings(env: Env): KafkaSettings {
  return {
    bootstrapServers: list(env.KAFKA_BOOTSTRAP_SERVERS),
    clientId: env.KAFKA_CLIENT_ID ?? "customer-support-agents",
    topicPrefix: env.KAFKA_TOPIC_PREFIX ?? "support.",
    group: env.KAFKA_GROUP ?? "support-agents",
    partitions: num(env, "KAFKA_PARTITIONS", 3),
    replicationFactor: num(env, "KAFKA_REPLICATION_FACTOR", 1),
    createTopics: bool(env, "KAFKA_CREATE_TOPICS", true),
    maxAttempts: num(env, "KAFKA_MAX_ATTEMPTS", 3),
    retryBackoffMs: num(env, "KAFKA_RETRY_BACKOFF_MS", 200),
    retryBackoffMaxMs: num(env, "KAFKA_RETRY_BACKOFF_MAX_MS", 5_000),
    security: parseKafkaSecurity(env),
  };
}

/**
 * pg options from DATABASE_URL with libpq's sslmode semantics: require and prefer encrypt without
 * verifying the server unless a CA is given (DATABASE_CA_CERT, PEM), verify-ca checks the chain,
 * verify-full also the host name. pg itself treats require as verify-full, which fails against RDS
 * or Azure without their CA bundle, so sslmode is taken out of the URL and mapped here.
 */
export function postgresConfig(
  url: string,
  caCert?: string,
): { connectionString: string; ssl?: false | ConnectionOptions } {
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    // The original error carries the whole URL, password included.
    throw new Error("DATABASE_URL is not a valid URL (percent-encode special characters in the password)");
  }
  const mode = parsed.searchParams.get("sslmode")?.toLowerCase();
  parsed.searchParams.delete("sslmode");
  const connectionString = parsed.toString();
  const ca = caCert ? { ca: caCert } : {};
  switch (mode) {
    case undefined:
      return { connectionString };
    case "disable":
      return { connectionString, ssl: false };
    case "allow":
    case "prefer":
    case "require":
    case "no-verify":
      return { connectionString, ssl: { rejectUnauthorized: Boolean(caCert), ...ca } };
    case "verify-ca":
      return { connectionString, ssl: { rejectUnauthorized: true, checkServerIdentity: () => undefined, ...ca } };
    case "verify-full":
      return { connectionString, ssl: { rejectUnauthorized: true, ...ca } };
    default:
      throw new Error(`unsupported sslmode "${mode}" in DATABASE_URL`);
  }
}

/** ioredis options: rediss:// switches TLS on; REDIS_CA_CERT (PEM) verifies a private CA such as Memorystore's. */
export function redisTls(url: string, caCert?: string): ConnectionOptions | undefined {
  if (!url.startsWith("rediss://")) return undefined;
  return caCert ? { ca: caCert } : {};
}

export function parseIngestMode(env: Env): IngestMode {
  const raw = (env.INGEST_MODE ?? "sync").trim().toLowerCase();
  if (raw === "sync" || raw === "kafka") return raw;
  throw new Error(`INGEST_MODE must be sync or kafka, got "${raw}"`);
}

export function loadSettings(env: Env = process.env): Settings {
  const kafka = loadKafkaSettings(env);
  const ingestMode = parseIngestMode(env);
  if (ingestMode === "kafka" && kafka.bootstrapServers.length === 0) {
    throw new Error("INGEST_MODE=kafka needs KAFKA_BOOTSTRAP_SERVERS (for example localhost:9092)");
  }
  const embeddingsProvider = (env.EMBEDDINGS_PROVIDER ?? "hashing").trim().toLowerCase();
  if (embeddingsProvider !== "hashing" && embeddingsProvider !== "openai") {
    throw new Error(`EMBEDDINGS_PROVIDER must be hashing or openai, got "${embeddingsProvider}"`);
  }
  const logLevel = (env.LOG_LEVEL ?? "info").trim().toLowerCase();
  if (!["debug", "info", "warn", "error", "silent"].includes(logLevel)) {
    throw new Error(`LOG_LEVEL must be debug, info, warn, error or silent, got "${logLevel}"`);
  }
  const businessDate = env.BUSINESS_DATE ?? "2026-12-01T12:00:00.000Z";
  if (Number.isNaN(Date.parse(businessDate))) throw new Error(`BUSINESS_DATE is not a date: "${businessDate}"`);
  return {
    port: num(env, "PORT", 3000),
    host: env.HOST ?? "0.0.0.0",
    databaseUrl: env.DATABASE_URL || undefined,
    databaseCaCert: env.DATABASE_CA_CERT || undefined,
    dbPoolMax: num(env, "DB_POOL_MAX", 10),
    dbMigrate: bool(env, "DB_MIGRATE", true),
    redisUrl: env.REDIS_URL || undefined,
    redisKeyPrefix: env.REDIS_KEY_PREFIX ?? "support:",
    redisCaCert: env.REDIS_CA_CERT || undefined,
    kafka,
    ingestMode,
    llm: {
      provider: selectProvider(env),
      openaiApiKey: env.OPENAI_API_KEY || undefined,
      openaiModel: env.OPENAI_MODEL ?? "gpt-4o-mini",
      openaiBaseUrl: (env.OPENAI_BASE_URL ?? "https://api.openai.com/v1").replace(/\/+$/, ""),
      anthropicApiKey: env.ANTHROPIC_API_KEY || undefined,
      anthropicModel: env.ANTHROPIC_MODEL ?? "claude-sonnet-5-5",
      anthropicBaseUrl: (env.ANTHROPIC_BASE_URL ?? "https://api.anthropic.com").replace(/\/+$/, ""),
      timeoutMs: num(env, "LLM_TIMEOUT_MS", 30_000),
      maxRetries: num(env, "LLM_MAX_RETRIES", 2),
      embeddingsProvider,
      embeddingsModel: env.OPENAI_EMBED_MODEL ?? "text-embedding-3-small",
    },
    budgets: {
      maxStepsPerTurn: num(env, "MAX_STEPS_PER_TURN", 12),
      maxToolCallsPerTurn: num(env, "MAX_TOOL_CALLS_PER_TURN", 8),
      maxTokensPerTurn: num(env, "MAX_TOKENS_PER_TURN", 40_000),
    },
    policy: {
      refundCapCents: {
        standard: num(env, "REFUND_CAP_STANDARD_CENTS", 10_000),
        plus: num(env, "REFUND_CAP_PLUS_CENTS", 25_000),
        vip: num(env, "REFUND_CAP_VIP_CENTS", 50_000),
      },
      creditCapCents: {
        standard: num(env, "CREDIT_CAP_STANDARD_CENTS", 5_000),
        plus: num(env, "CREDIT_CAP_PLUS_CENTS", 10_000),
        vip: num(env, "CREDIT_CAP_VIP_CENTS", 20_000),
      },
      goodwillMaxCents: num(env, "GOODWILL_MAX_CENTS", 2_500),
      maxActionsPerConversation: num(env, "MAX_ACTIONS_PER_CONVERSATION", 3),
      maxVerificationAttempts: num(env, "MAX_VERIFICATION_ATTEMPTS", 3),
      maxVerificationFailuresPerDay: num(env, "MAX_VERIFICATION_FAILURES_PER_DAY", 10),
    },
    messagesPerMinute: num(env, "MESSAGES_PER_MINUTE", 20),
    consoleApiKeys: list(env.CONSOLE_API_KEYS),
    businessDate: new Date(businessDate).toISOString(),
    streamTokenDelayMs: num(env, "STREAM_TOKEN_DELAY_MS", 0),
    corsOrigin: env.CORS_ORIGIN || undefined,
    workerHeartbeatFile: env.WORKER_HEARTBEAT_FILE || undefined,
    logLevel: logLevel as Settings["logLevel"],
  };
}
