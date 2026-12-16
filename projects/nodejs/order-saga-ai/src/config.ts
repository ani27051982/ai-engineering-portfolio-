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

export function loadSettings(env: Env = process.env): Settings {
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
  };
}

export const DEFAULT_POLICY: AgentPolicy = loadSettings({}).policy;
export const DEFAULT_BROKER: BrokerSettings = loadSettings({}).broker;
