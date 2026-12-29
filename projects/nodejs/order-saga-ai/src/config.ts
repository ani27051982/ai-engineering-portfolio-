// Author: Animesh Kumar Dubey

/** Settings read from environment variables. Every value has a default so the project runs offline. */
import { readFileSync } from "node:fs";
import type { ConnectionOptions } from "node:tls";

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

/** queue: the database-backed queue (SQLite offline, Postgres with DATABASE_URL). kafka: Apache Kafka. */
export type TransportName = "queue" | "kafka";

export interface DatabaseSettings {
  /** postgresql://user:pass@host:5432/db. When set, Postgres is the system of record; otherwise SQLite at dbPath. */
  url?: string;
  /** CA bundle (PEM) that verifies the server certificate, from DATABASE_CA_CERT (PEM text or a file path). */
  caCert?: string;
  poolMax: number;
  /** Apply pending node-pg-migrate migrations on start. */
  migrate: boolean;
}

export interface RedisSettings {
  /** redis://host:6379/N, or rediss:// for TLS. When unset, nothing is cached and idempotency is enforced by the database alone. */
  url?: string;
  /** CA (PEM) for a server certificate outside the system trust store, from REDIS_CA_CERT (PEM text or a file path). */
  caCert?: string;
  keyPrefix: string;
  idempotencyTtlSeconds: number;
  idempotencyLockSeconds: number;
  orderViewTtlSeconds: number;
  decisionTtlSeconds: number;
  commandTimeoutMs: number;
}

export const SECURITY_PROTOCOLS = ["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"] as const;
export type SecurityProtocol = (typeof SECURITY_PROTOCOLS)[number];

export interface KafkaSecurity {
  protocol: SecurityProtocol;
  /** TLS to the brokers (SSL and SASL_SSL). */
  ssl: boolean;
  /** CA bundle (PEM) for the brokers' certificates, from KAFKA_SSL_CA_LOCATION; the system trust store otherwise. */
  ca?: string;
  sasl?: { mechanism: "plain" | "scram-sha-256" | "scram-sha-512"; username: string; password: string };
}

export interface KafkaSettings {
  /** Comma-separated host:port list; required when the transport is kafka. */
  bootstrapServers: string[];
  clientId: string;
  /** KAFKA_SECURITY_PROTOCOL and KAFKA_SASL_*: PLAINTEXT by default, SASL_SSL for the managed services. */
  security: KafkaSecurity;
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

/**
 * What a process runs. "all" (the default) serves the API and runs the relay and consumers, as one
 * process does on a laptop. In a deployment, "api" serves HTTP only and "worker" runs the outbox
 * relay and the consumers, with a small probe server on the same port.
 */
export type ProcessRole = "all" | "api" | "worker";

export interface SignInSettings {
  /** The Keycloak realm, as tokens name it. */
  issuer: string;
  /** Where this process reads the realm's public keys: inside a cluster, Keycloak's own Service. */
  jwksUri: string;
  /** Tokens for any other project are refused. */
  audience: string;
}

export interface Settings {
  role: ProcessRole;
  port: number;
  host: string;
  /** Sign-in is on when OIDC_ISSUER_URI and OIDC_AUDIENCE are set; without it the API serves this computer only. */
  signIn?: SignInSettings;
  dbPath: string;
  database: DatabaseSettings;
  redis: RedisSettings;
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

export function selectRole(env: Env): ProcessRole {
  const raw = (env.PROCESS_ROLE ?? "all").trim().toLowerCase();
  if (raw === "all" || raw === "api" || raw === "worker") return raw;
  throw new Error(`PROCESS_ROLE must be all, api or worker, got "${raw}"`);
}

export function selectTransport(env: Env): TransportName {
  const raw = (env.MESSAGE_TRANSPORT ?? "queue").trim().toLowerCase();
  if (raw === "queue" || raw === "kafka") return raw;
  // The database queue was called "sqlite" before it could also run on Postgres; the old value still works.
  if (raw === "sqlite") return "queue";
  throw new Error(`MESSAGE_TRANSPORT must be queue or kafka, got "${raw}"`);
}

const LOG_LEVELS = ["nothing", "error", "warn", "info", "debug"] as const;

/**
 * PEM text as given, or the contents of the file the value names. The cloud secret stores deliver
 * a CA as text (Memorystore's server CA arrives in REDIS_CA_CERT); a mounted file works too.
 */
export function readPem(name: string, value: string | undefined): string | undefined {
  const raw = value?.trim();
  if (!raw) return undefined;
  if (raw.includes("-----BEGIN ")) return raw;
  let text: string;
  try {
    text = readFileSync(raw, "utf8");
  } catch (err) {
    throw new Error(`${name} must be PEM text or the path of a PEM file; cannot read "${raw}": ${(err as Error).message}`);
  }
  if (!text.includes("-----BEGIN ")) throw new Error(`${name} names "${raw}", which holds no PEM certificate`);
  return text;
}

const MECHANISMS = { PLAIN: "plain", "SCRAM-SHA-256": "scram-sha-256", "SCRAM-SHA-512": "scram-sha-512" } as const;

/**
 * KAFKA_SECURITY_PROTOCOL (PLAINTEXT by default), KAFKA_SASL_MECHANISM, KAFKA_SASL_USERNAME,
 * KAFKA_SASL_PASSWORD and KAFKA_SSL_CA_LOCATION. MSK takes SASL_SSL with SCRAM-SHA-512 on 9096 (or SSL
 * on 9094), Event Hubs SASL_SSL with PLAIN on 9093 (user "$ConnectionString", the connection string as
 * password), Google Managed Kafka SASL_SSL with PLAIN (service account email and base64 key).
 * OAUTHBEARER and AWS_MSK_IAM need a token provider kafkajs does not ship, so they are refused here
 * with a message instead of failing at connect time. Error messages never contain the password.
 */
export function parseKafkaSecurity(env: Env): KafkaSecurity {
  const protocol = (env.KAFKA_SECURITY_PROTOCOL?.trim() || "PLAINTEXT").toUpperCase();
  if (!(SECURITY_PROTOCOLS as readonly string[]).includes(protocol)) {
    throw new Error(`KAFKA_SECURITY_PROTOCOL must be one of ${SECURITY_PROTOCOLS.join(", ")}, got "${protocol}"`);
  }
  const p = protocol as SecurityProtocol;
  const ssl = p === "SSL" || p === "SASL_SSL";
  const ca = readPem("KAFKA_SSL_CA_LOCATION", env.KAFKA_SSL_CA_LOCATION);
  if (ca && !ssl) throw new Error(`KAFKA_SSL_CA_LOCATION is set but KAFKA_SECURITY_PROTOCOL=${p} does not use TLS`);
  const base: KafkaSecurity = { protocol: p, ssl, ...(ca ? { ca } : {}) };
  if (p === "PLAINTEXT" || p === "SSL") return base;
  const mechanismRaw = (env.KAFKA_SASL_MECHANISM?.trim() || "PLAIN").toUpperCase();
  if (mechanismRaw === "OAUTHBEARER" || mechanismRaw === "AWS_MSK_IAM") {
    throw new Error(
      `KAFKA_SASL_MECHANISM=${mechanismRaw} needs a token provider kafkajs does not ship; use SCRAM-SHA-512 (MSK on 9096) or PLAIN (Event Hubs, Google Managed Kafka)`,
    );
  }
  const mechanism = MECHANISMS[mechanismRaw as keyof typeof MECHANISMS];
  if (!mechanism) throw new Error(`KAFKA_SASL_MECHANISM must be PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512, got "${mechanismRaw}"`);
  const username = env.KAFKA_SASL_USERNAME ?? "";
  const password = env.KAFKA_SASL_PASSWORD ?? "";
  if (!username || !password) throw new Error(`KAFKA_SECURITY_PROTOCOL=${p} needs KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD`);
  return { ...base, sasl: { mechanism, username, password } };
}

/**
 * pg options from DATABASE_URL with libpq's sslmode names, so the URL Terraform writes
 * (postgresql://user:pass@host:5432/db?sslmode=require) works against RDS, Azure Flexible Server and
 * Cloud SQL. pg on its own treats sslmode=require as verify-full, which fails without the provider's
 * CA bundle, so sslmode is taken out of the URL and mapped here: disable turns TLS off; require (and
 * no-verify) encrypts, and checks the chain but not the host name when DATABASE_CA_CERT is set;
 * verify-ca checks the chain but not the host name; verify-full checks both. No sslmode keeps pg's
 * default (no TLS), as before. One difference from libpq: allow and prefer are treated as require,
 * because pg cannot fall back to plaintext.
 */
export function postgresConfig(url: string, caCert?: string): { connectionString: string; ssl?: false | ConnectionOptions } {
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    throw new Error("DATABASE_URL is not a valid URL (expected postgresql://user:password@host:5432/database)");
  }
  if (parsed.protocol !== "postgresql:" && parsed.protocol !== "postgres:") {
    throw new Error(`DATABASE_URL must start with postgresql:// or postgres://, got "${parsed.protocol}//"`);
  }
  const mode = parsed.searchParams.get("sslmode")?.toLowerCase();
  if (mode === undefined) return { connectionString: url };
  parsed.searchParams.delete("sslmode");
  const connectionString = parsed.toString();
  const ca = caCert ? { ca: caCert } : {};
  switch (mode) {
    case "disable":
      return { connectionString, ssl: false };
    case "allow":
    case "prefer":
    case "require":
    case "no-verify":
      return { connectionString, ssl: caCert ? { rejectUnauthorized: true, checkServerIdentity: () => undefined, ...ca } : { rejectUnauthorized: false } };
    case "verify-ca":
      return { connectionString, ssl: { rejectUnauthorized: true, checkServerIdentity: () => undefined, ...ca } };
    case "verify-full":
      return { connectionString, ssl: { rejectUnauthorized: true, ...ca } };
    default:
      throw new Error(`DATABASE_URL has an unsupported sslmode "${mode}" (disable, allow, prefer, require, verify-ca or verify-full)`);
  }
}

/** DATABASE_URL and DATABASE_CA_CERT, checked; what the migration entrypoint needs and nothing else. */
export function loadDatabaseSettings(env: Env): DatabaseSettings {
  const url = env.DATABASE_URL || undefined;
  const caCert = readPem("DATABASE_CA_CERT", env.DATABASE_CA_CERT);
  if (url) postgresConfig(url, caCert); // rejects a bad URL or sslmode at start, not on the first query
  return {
    ...(url ? { url } : {}),
    ...(caCert ? { caCert } : {}),
    poolMax: num(env, "PG_POOL_MAX", 10),
    migrate: (env.DB_MIGRATE ?? "true") !== "false",
  };
}

/** ioredis TLS options: rediss:// turns TLS on, plus REDIS_CA_CERT when set. redis:// stays plaintext. */
export function redisTls(url: string, caCert?: string): ConnectionOptions | undefined {
  if (!url.startsWith("rediss://")) return undefined;
  return caCert ? { ca: caCert } : {};
}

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
    security: parseKafkaSecurity(env),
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

const OWN_COMPUTER = new Set(["localhost", "127.0.0.1", "::1"]);

function httpUrl(name: string, value: string): URL {
  const url = URL.parse(value);
  if (url?.protocol !== "https:" && url?.protocol !== "http:") throw new Error(`${name} must be an http or https address, got "${value}"`);
  return url;
}

/** OIDC_ISSUER_URI, OIDC_AUDIENCE and OIDC_JWKS_URI. Undefined when none is set: sign-in is off. */
export function loadSignIn(env: Env): SignInSettings | undefined {
  const issuer = env.OIDC_ISSUER_URI?.trim();
  const audience = env.OIDC_AUDIENCE?.trim();
  if (!issuer && !audience) return undefined;
  if (!issuer || !audience) throw new Error("sign-in needs both OIDC_ISSUER_URI and OIDC_AUDIENCE");
  const { protocol, hostname } = httpUrl("OIDC_ISSUER_URI", issuer);
  if (protocol !== "https:" && !OWN_COMPUTER.has(hostname)) throw new Error("OIDC_ISSUER_URI must start with https, except on your own computer");
  const jwksUri = env.OIDC_JWKS_URI?.trim() || `${issuer}/protocol/openid-connect/certs`;
  httpUrl("OIDC_JWKS_URI", jwksUri);
  return { issuer, audience, jwksUri };
}

/**
 * Refuses to serve orders without sign-in where somebody else could reach them: on a real database,
 * or on an address other than this computer's own. A worker serves probes only.
 */
export function checkOpenDoors(settings: Settings): void {
  if (settings.signIn || settings.role === "worker") return;
  if (settings.database.url) throw new Error("DATABASE_URL is set, so sign-in must be on: set OIDC_ISSUER_URI and OIDC_AUDIENCE (docker compose does it)");
  if (!OWN_COMPUTER.has(settings.host)) throw new Error(`without sign-in the API serves this computer only: HOST must not be ${settings.host}`);
}

export function loadSettings(env: Env = process.env): Settings {
  const transport = selectTransport(env);
  const kafka = loadKafkaSettings(env);
  if (transport === "kafka" && kafka.bootstrapServers.length === 0) {
    throw new Error("MESSAGE_TRANSPORT=kafka needs KAFKA_BOOTSTRAP_SERVERS (for example localhost:9092)");
  }
  const redisUrl = env.REDIS_URL || undefined;
  if (redisUrl && !/^rediss?:\/\//.test(redisUrl)) throw new Error("REDIS_URL must start with redis:// or rediss:// (TLS)");
  const redisCaCert = readPem("REDIS_CA_CERT", env.REDIS_CA_CERT);
  const role = selectRole(env);
  const signIn = loadSignIn(env);
  return {
    role,
    port: num(env, "PORT", 3000),
    host: env.HOST ?? (signIn || role === "worker" ? "0.0.0.0" : "127.0.0.1"),
    ...(signIn ? { signIn } : {}),
    dbPath: env.DB_PATH ?? "data/orders.db",
    database: loadDatabaseSettings(env),
    redis: {
      url: redisUrl,
      ...(redisCaCert ? { caCert: redisCaCert } : {}),
      keyPrefix: env.REDIS_KEY_PREFIX ?? "saga:",
      idempotencyTtlSeconds: num(env, "IDEMPOTENCY_TTL_SECONDS", 86_400),
      idempotencyLockSeconds: num(env, "IDEMPOTENCY_LOCK_SECONDS", 30),
      orderViewTtlSeconds: num(env, "ORDER_CACHE_TTL_SECONDS", 30),
      decisionTtlSeconds: num(env, "DECISION_CACHE_TTL_SECONDS", 86_400),
      commandTimeoutMs: num(env, "REDIS_COMMAND_TIMEOUT_MS", 500),
    },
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
