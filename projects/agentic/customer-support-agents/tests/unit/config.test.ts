// Tests for config loading: defaults, provider choice, validation, Kafka,
// Postgres and Redis TLS.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from "vitest";
import {
  loadSettings,
  parseIngestMode,
  parseKafkaSecurity,
  postgresConfig,
  redisTls,
  selectProvider,
} from "../../src/config.js";

describe("config", () => {
  it("defaults to the offline stand-in and in-process backends", () => {
    const s = loadSettings({});
    expect(s.llm.provider).toBe("standin");
    expect(s.databaseUrl).toBeUndefined();
    expect(s.redisKeyPrefix).toBe("support:");
    expect(s.kafka.topicPrefix).toBe("support.");
    expect(s.llm.openaiModel).toBe("gpt-4o-mini");
    expect(s.llm.anthropicModel).toBe("claude-sonnet-5-5");
    expect(s.llm.embeddingsModel).toBe("text-embedding-3-small");
    expect(s.policy.refundCapCents).toEqual({ standard: 10_000, plus: 25_000, vip: 50_000 });
  });

  it("takes model names and caps from the environment", () => {
    const s = loadSettings({ OPENAI_MODEL: "my-model", REFUND_CAP_VIP_CENTS: "70000", CONSOLE_API_KEYS: "a, b" });
    expect(s.llm.openaiModel).toBe("my-model");
    expect(s.policy.refundCapCents.vip).toBe(70_000);
    expect(s.consoleApiKeys).toEqual(["a", "b"]);
  });

  it("picks a provider from the keys unless LLM_PROVIDER says otherwise", () => {
    expect(selectProvider({ OPENAI_API_KEY: "k" })).toBe("openai");
    expect(selectProvider({ OPENAI_API_KEY: "k", ANTHROPIC_API_KEY: "k" })).toBe("anthropic");
    expect(selectProvider({ ANTHROPIC_API_KEY: "k", LLM_PROVIDER: "standin" })).toBe("standin");
    expect(() => selectProvider({ LLM_PROVIDER: "other-vendor" })).toThrow(/LLM_PROVIDER/);
  });

  it("rejects bad numbers, dates and enums with the variable name", () => {
    expect(() => loadSettings({ PORT: "abc" })).toThrow(/PORT/);
    expect(() => loadSettings({ BUSINESS_DATE: "soon" })).toThrow(/BUSINESS_DATE/);
    expect(() => loadSettings({ LOG_LEVEL: "loud" })).toThrow(/LOG_LEVEL/);
    expect(() => loadSettings({ EMBEDDINGS_PROVIDER: "other" })).toThrow(/EMBEDDINGS_PROVIDER/);
  });

  it("needs Kafka for the kafka ingest mode", () => {
    expect(parseIngestMode({})).toBe("sync");
    expect(() => loadSettings({ INGEST_MODE: "kafka" })).toThrow(/KAFKA_BOOTSTRAP_SERVERS/);
    expect(
      loadSettings({ INGEST_MODE: "kafka", KAFKA_BOOTSTRAP_SERVERS: "a:9092,b:9092" }).kafka.bootstrapServers,
    ).toEqual(["a:9092", "b:9092"]);
  });

  it("maps Kafka security for MSK, Event Hubs and Managed Kafka", () => {
    expect(parseKafkaSecurity({})).toEqual({ protocol: "PLAINTEXT", ssl: false });
    expect(parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: "SSL" })).toEqual({ protocol: "SSL", ssl: true });
    const scram = parseKafkaSecurity({
      KAFKA_SECURITY_PROTOCOL: "SASL_SSL",
      KAFKA_SASL_MECHANISM: "SCRAM-SHA-512",
      KAFKA_SASL_USERNAME: "u",
      KAFKA_SASL_PASSWORD: "p",
    });
    expect(scram.sasl).toEqual({ mechanism: "scram-sha-512", username: "u", password: "p" });
    const eh = parseKafkaSecurity({
      KAFKA_SECURITY_PROTOCOL: "SASL_SSL",
      KAFKA_SASL_USERNAME: "$ConnectionString",
      KAFKA_SASL_PASSWORD: "Endpoint=sb://x",
    });
    expect(eh.sasl?.mechanism).toBe("plain");
    expect(() =>
      parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: "SASL_SSL", KAFKA_SASL_MECHANISM: "OAUTHBEARER" }),
    ).toThrow(/token provider/);
    expect(() => parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: "SASL_SSL" })).toThrow(/USERNAME/);
  });

  it("does not repeat the password when DATABASE_URL cannot be parsed", () => {
    let error: (Error & { input?: string }) | undefined;
    try {
      postgresConfig("postgres://u:pa/ss@h/db");
    } catch (err) {
      error = err as Error;
    }
    expect(error?.message).toMatch(/DATABASE_URL is not a valid URL/);
    expect(error?.input).toBeUndefined();
    expect(`${error?.stack}${JSON.stringify(error)}`).not.toContain("pa/ss");
  });
  it("maps sslmode the way libpq does", () => {
    expect(postgresConfig("postgres://u:p@h/db")).toEqual({ connectionString: "postgres://u:p@h/db" });
    expect(postgresConfig("postgres://u:p@h/db?sslmode=disable").ssl).toBe(false);
    const req = postgresConfig("postgres://u:p@h/db?sslmode=require");
    expect(req.connectionString).not.toContain("sslmode");
    expect(req.ssl).toEqual({ rejectUnauthorized: false });
    expect(postgresConfig("postgres://u:p@h/db?sslmode=require", "PEM").ssl).toEqual({
      rejectUnauthorized: true,
      ca: "PEM",
    });
    expect(postgresConfig("postgres://u:p@h/db?sslmode=verify-full").ssl).toEqual({ rejectUnauthorized: true });
    expect(() => postgresConfig("postgres://u:p@h/db?sslmode=weird")).toThrow(/sslmode/);
  });

  it("turns TLS on for rediss:// only", () => {
    expect(redisTls("redis://localhost:6379/15")).toBeUndefined();
    expect(redisTls("rediss://cache:6380")).toEqual({});
    expect(redisTls("rediss://cache:6380", "PEM")).toEqual({ ca: "PEM" });
  });
});
