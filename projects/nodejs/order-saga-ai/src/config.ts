/** Settings read from environment variables. Every value has a default so the project runs offline. */

export type ProviderName = "stub" | "openai" | "anthropic";

export interface AgentPolicy {
  /** Decisions below this confidence go to the human review queue. */
  confidenceThreshold: number;
  /** Largest amount (cents) the agent may refund or credit on its own. */
  refundLimitCents: number;
  /** Largest price difference (cents) the agent may absorb when it substitutes an item. */
  substitutionLimitCents: number;
  /** How many times the agent may ask the saga to retry a declined payment. */
  maxPaymentRetries: number;
}

export interface BrokerSettings {
  maxAttempts: number;
  visibilityTimeoutMs: number;
  backoffBaseMs: number;
  backoffMaxMs: number;
}

export type TransportName = "sqlite" | "kafka";

export interface KafkaSettings {
  /** Comma-separated host:port list; required when the transport is kafka. */
  bootstrapServers: string[];
  clientId: string;
  /** Prepended to every topic name (empty by default); tests and the demo use a unique prefix per run. */
  topicPrefix: string;
  /** Consumer group ids are <groupPrefix>.<consumer>, plus .retry for each retry group. */
  groupPrefix: string;
  deadLetterTopic: string;
  partitions: number;
  replicationFactor: number;
  /** Create missing topics with the admin client on start. */
  createTopics: boolean;
  /** Retries inside one producer send before the relay gives up on the batch and tries again later. */
  producerRetries: number;
  connectionTimeoutMs: number;
  requestTimeoutMs: number;
  logLevel: "nothing" | "error" | "warn" | "info" | "debug";
}

export interface Settings {
  port: number;
  host: string;
  dbPath: string;
  pollIntervalMs: number;
  traceConsole: boolean;
  provider: ProviderName;
  openaiApiKey?: string;
  openaiModel: string;
  openaiBaseUrl: string;
  anthropicApiKey?: string;
  anthropicModel: string;
  llmTimeoutMs: number;
  policy: AgentPolicy;
  broker: BrokerSettings;
  transport: TransportName;
  kafka: KafkaSettings;
}

type Env = Record<string, string | undefined>;

function num(env: Env, key: string, fallback: number): number {
  const raw = env[key];
  if (raw === undefined || raw === "") return fallback;
  const value = Number(raw);
  if (!Number.isFinite(value)) throw new Error(`${key} must be a number, got "${raw}"`);
  return value;
}

/** LLM_PROVIDER wins; otherwise Anthropic if its key is set, then OpenAI, then the offline stand-in. */
export function selectProvider(env: Env): ProviderName {
  const explicit = env.LLM_PROVIDER?.trim().toLowerCase();
  if (explicit) {
    if (explicit === "stub" || explicit === "openai" || explicit === "anthropic") return explicit;
    throw new Error(`LLM_PROVIDER must be stub, openai or anthropic, got "${explicit}"`);
  }
  if (env.ANTHROPIC_API_KEY) return "anthropic";
  if (env.OPENAI_API_KEY) return "openai";
  return "stub";
}

export function selectTransport(env: Env): TransportName {
  const raw = (env.MESSAGE_TRANSPORT ?? "sqlite").trim().toLowerCase();
  if (raw === "sqlite" || raw === "kafka") return raw;
  throw new Error(`MESSAGE_TRANSPORT must be sqlite or kafka, got "${raw}"`);
}

const LOG_LEVELS = ["nothing", "error", "warn", "info", "debug"] as const;

export function loadKafkaSettings(env: Env): KafkaSettings {
  const logLevel = (env.KAFKA_LOG_LEVEL ?? "warn").trim().toLowerCase();
  if (!(LOG_LEVELS as readonly string[]).includes(logLevel)) {
    throw new Error(`KAFKA_LOG_LEVEL must be one of ${LOG_LEVELS.join(", ")}, got "${logLevel}"`);
  }
  return {
    bootstrapServers: (env.KAFKA_BOOTSTRAP_SERVERS ?? "")
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean),
    clientId: env.KAFKA_CLIENT_ID ?? "order-saga-ai",
    topicPrefix: env.KAFKA_TOPIC_PREFIX ?? "",
    groupPrefix: env.KAFKA_GROUP_PREFIX ?? "order-saga",
    deadLetterTopic: env.KAFKA_DEAD_LETTER_TOPIC ?? "dead-letters",
    partitions: num(env, "KAFKA_PARTITIONS", 3),
    replicationFactor: num(env, "KAFKA_REPLICATION_FACTOR", 1),
    createTopics: (env.KAFKA_CREATE_TOPICS ?? "true") !== "false",
    producerRetries: num(env, "KAFKA_PRODUCER_RETRIES", 5),
    connectionTimeoutMs: num(env, "KAFKA_CONNECTION_TIMEOUT_MS", 3000),
    requestTimeoutMs: num(env, "KAFKA_REQUEST_TIMEOUT_MS", 30000),
    logLevel: logLevel as KafkaSettings["logLevel"],
  };
}

export function loadSettings(env: Env = process.env): Settings {
  const transport = selectTransport(env);
  const kafka = loadKafkaSettings(env);
  if (transport === "kafka" && kafka.bootstrapServers.length === 0) {
    throw new Error("MESSAGE_TRANSPORT=kafka needs KAFKA_BOOTSTRAP_SERVERS (for example localhost:9092)");
  }
  return {
    port: num(env, "PORT", 3000),
    host: env.HOST ?? "0.0.0.0",
    dbPath: env.DB_PATH ?? "data/orders.db",
    pollIntervalMs: num(env, "POLL_INTERVAL_MS", 50),
    traceConsole: env.TRACE_CONSOLE === "true",
    provider: selectProvider(env),
    openaiApiKey: env.OPENAI_API_KEY,
    openaiModel: env.OPENAI_MODEL ?? "gpt-4o-mini",
    openaiBaseUrl: (env.OPENAI_BASE_URL ?? "https://api.openai.com/v1").replace(/\/+$/, ""),
    anthropicApiKey: env.ANTHROPIC_API_KEY,
    anthropicModel: env.ANTHROPIC_MODEL ?? "claude-sonnet-5-5",
    llmTimeoutMs: num(env, "LLM_TIMEOUT_MS", 20000),
    policy: {
      confidenceThreshold: num(env, "AGENT_CONFIDENCE_THRESHOLD", 0.7),
      refundLimitCents: num(env, "AGENT_REFUND_LIMIT_CENTS", 25000),
      substitutionLimitCents: num(env, "AGENT_SUBSTITUTION_LIMIT_CENTS", 2000),
      maxPaymentRetries: num(env, "AGENT_MAX_PAYMENT_RETRIES", 1),
    },
    broker: {
      maxAttempts: num(env, "BROKER_MAX_ATTEMPTS", 5),
      visibilityTimeoutMs: num(env, "BROKER_VISIBILITY_TIMEOUT_MS", 30000),
      backoffBaseMs: num(env, "BROKER_BACKOFF_BASE_MS", 100),
      backoffMaxMs: num(env, "BROKER_BACKOFF_MAX_MS", 5000),
    },
    transport,
    kafka,
  };
}

export const DEFAULT_POLICY: AgentPolicy = loadSettings({}).policy;
export const DEFAULT_BROKER: BrokerSettings = loadSettings({}).broker;
