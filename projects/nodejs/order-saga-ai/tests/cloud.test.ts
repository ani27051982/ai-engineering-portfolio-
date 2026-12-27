// Author: Animesh Kumar Dubey

/**
 * Settings for managed services: Kafka over TLS and SASL, rediss:// with a private CA, and the
 * sslmode in the DATABASE_URL Terraform writes. No server is contacted.
 */
import { execFile } from "node:child_process";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { describe, expect, it } from "vitest";
import { loadDatabaseSettings, loadKafkaSettings, loadSettings, parseKafkaSecurity, postgresConfig, readPem, redisTls } from "../src/config.js";
import { createKafkaJsClient, kafkaConfig } from "../src/messaging/kafka/kafkajs.js";
import { PostgresStore } from "../src/store/postgres.js";

const PEM = "-----BEGIN CERTIFICATE-----\nMIIBfake\n-----END CERTIFICATE-----\n";
const SECRET = "not-a-real-password-123";
const run = promisify(execFile);

function pemFile(): string {
  const path = join(mkdtempSync(join(tmpdir(), "order-saga-")), "ca.pem");
  writeFileSync(path, PEM);
  return path;
}

describe("Kafka security settings", () => {
  it("defaults to PLAINTEXT with no TLS and no SASL, as before", () => {
    const s = loadKafkaSettings({ KAFKA_BOOTSTRAP_SERVERS: "localhost:9092" });
    expect(s.security).toEqual({ protocol: "PLAINTEXT", ssl: false });
    expect(s).toMatchObject({ replicationFactor: 1, createTopics: true });
    const config = kafkaConfig(s);
    expect(config).toMatchObject({ clientId: "order-saga-ai", brokers: ["localhost:9092"], ssl: false, connectionTimeout: 3000, requestTimeout: 30000 });
    expect(config.sasl).toBeUndefined();
  });

  it("maps MSK SCRAM, Event Hubs PLAIN and SSL-only to kafkajs options", () => {
    const msk = loadKafkaSettings({
      KAFKA_BOOTSTRAP_SERVERS: "b-1.example:9096,b-2.example:9096",
      KAFKA_SECURITY_PROTOCOL: "sasl_ssl",
      KAFKA_SASL_MECHANISM: "scram-sha-512",
      KAFKA_SASL_USERNAME: "order_saga_ai",
      KAFKA_SASL_PASSWORD: SECRET,
      KAFKA_REPLICATION_FACTOR: "3",
    });
    expect(msk.replicationFactor).toBe(3);
    expect(kafkaConfig(msk)).toMatchObject({
      brokers: ["b-1.example:9096", "b-2.example:9096"],
      ssl: true,
      sasl: { mechanism: "scram-sha-512", username: "order_saga_ai", password: SECRET },
    });

    const eventHubs = parseKafkaSecurity({
      KAFKA_SECURITY_PROTOCOL: "SASL_SSL",
      KAFKA_SASL_MECHANISM: "PLAIN",
      KAFKA_SASL_USERNAME: "$ConnectionString",
      KAFKA_SASL_PASSWORD: "Endpoint=sb://example/;SharedAccessKeyName=k;SharedAccessKey=x",
    });
    expect(eventHubs).toMatchObject({ protocol: "SASL_SSL", ssl: true, sasl: { mechanism: "plain", username: "$ConnectionString" } });
    expect(parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: "SSL", KAFKA_SASL_MECHANISM: "PLAIN" })).toEqual({ protocol: "SSL", ssl: true });
    expect(parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: "SASL_PLAINTEXT", KAFKA_SASL_MECHANISM: "SCRAM-SHA-256", KAFKA_SASL_USERNAME: "u", KAFKA_SASL_PASSWORD: "p" })).toEqual({
      protocol: "SASL_PLAINTEXT",
      ssl: false,
      sasl: { mechanism: "scram-sha-256", username: "u", password: "p" },
    });
  });

  it("passes a KAFKA_SSL_CA_LOCATION bundle, as a file path or PEM text, to TLS", () => {
    const fromFile = loadKafkaSettings({ KAFKA_SECURITY_PROTOCOL: "SSL", KAFKA_SSL_CA_LOCATION: pemFile() });
    expect(kafkaConfig(fromFile).ssl).toEqual({ ca: [PEM] });
    expect(parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: "SASL_SSL", KAFKA_SASL_USERNAME: "u", KAFKA_SASL_PASSWORD: "p", KAFKA_SSL_CA_LOCATION: PEM }).ca).toBe(PEM.trim());
    expect(() => parseKafkaSecurity({ KAFKA_SSL_CA_LOCATION: PEM })).toThrow(/does not use TLS/);
    expect(() => parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: "SSL", KAFKA_SSL_CA_LOCATION: "/nonexistent/ca.pem" })).toThrow(/KAFKA_SSL_CA_LOCATION/);
  });

  it("rejects bad protocols, mechanisms and missing credentials without echoing the password", () => {
    expect(() => loadSettings({ KAFKA_SECURITY_PROTOCOL: "TLS" })).toThrow(/KAFKA_SECURITY_PROTOCOL must be one of/);
    expect(() => parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: "SASL_SSL", KAFKA_SASL_MECHANISM: "GSSAPI", KAFKA_SASL_USERNAME: "u", KAFKA_SASL_PASSWORD: SECRET })).toThrow(
      /PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512/,
    );
    expect(() => parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: "SASL_SSL", KAFKA_SASL_MECHANISM: "OAUTHBEARER", KAFKA_SASL_USERNAME: "sa@example" })).toThrow(/token provider/);
    expect(() => parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: "SASL_SSL", KAFKA_SASL_USERNAME: "u" })).toThrow(/KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD/);
    for (const env of [
      { KAFKA_SECURITY_PROTOCOL: "SASL_SSL", KAFKA_SASL_MECHANISM: "NOPE", KAFKA_SASL_USERNAME: "u", KAFKA_SASL_PASSWORD: SECRET },
      { KAFKA_SECURITY_PROTOCOL: "SASL_SSL", KAFKA_SASL_PASSWORD: SECRET },
    ]) {
      expect(() => parseKafkaSecurity(env)).toThrow();
      try {
        parseKafkaSecurity(env);
      } catch (err) {
        expect((err as Error).message).not.toContain(SECRET);
      }
    }
  });

  it("builds a SASL_SSL client without connecting", async () => {
    const client = await createKafkaJsClient(
      loadKafkaSettings({
        KAFKA_BOOTSTRAP_SERVERS: "127.0.0.1:9",
        KAFKA_SECURITY_PROTOCOL: "SASL_SSL",
        KAFKA_SASL_MECHANISM: "SCRAM-SHA-512",
        KAFKA_SASL_USERNAME: "u",
        KAFKA_SASL_PASSWORD: SECRET,
        KAFKA_LOG_LEVEL: "nothing",
      }),
    );
    expect(client.name).toBe("kafkajs");
    expect(client.admin()).toBeDefined();
  });
});

describe("Redis TLS settings", () => {
  it("turns TLS on for rediss:// and adds REDIS_CA_CERT as PEM text or a file", () => {
    expect(redisTls("redis://localhost:6379/7")).toBeUndefined();
    expect(redisTls("redis://localhost:6379/7", PEM)).toBeUndefined();
    expect(redisTls("rediss://:token@cache.example:6380/7")).toEqual({});
    expect(redisTls("rediss://cache.example:6378/7", PEM)).toEqual({ ca: PEM });

    expect(loadSettings({ REDIS_URL: "redis://localhost:6379/7" }).redis.caCert).toBeUndefined();
    expect(loadSettings({ REDIS_URL: "rediss://cache.example:6378/7", REDIS_CA_CERT: PEM }).redis).toMatchObject({ url: "rediss://cache.example:6378/7", caCert: PEM.trim() });
    expect(loadSettings({ REDIS_URL: "rediss://cache.example:6378/7", REDIS_CA_CERT: pemFile() }).redis.caCert).toBe(PEM);
    expect(() => loadSettings({ REDIS_URL: "http://cache.example" })).toThrow(/redis:\/\/ or rediss:\/\//);
    expect(() => loadSettings({ REDIS_URL: "rediss://cache.example", REDIS_CA_CERT: "/nonexistent/ca.pem" })).toThrow(/REDIS_CA_CERT/);
  });
});

describe("Postgres sslmode", () => {
  const url = "postgresql://order_saga_ai_app:pw@db.internal:5432/order_saga_ai";

  it("leaves a URL without sslmode as it is", () => {
    expect(postgresConfig(url)).toEqual({ connectionString: url });
    expect(loadSettings({}).database.url).toBeUndefined();
  });

  it("maps the Terraform URL (sslmode=require) to TLS without verification unless a CA is given", () => {
    expect(postgresConfig(`${url}?sslmode=require`)).toEqual({ connectionString: url, ssl: { rejectUnauthorized: false } });
    // With a CA the chain is checked but not the host name, as in libpq: Cloud SQL is reached by IP address.
    const required = postgresConfig(`${url}?sslmode=require`, PEM).ssl as { checkServerIdentity: () => unknown };
    expect(required).toEqual({ rejectUnauthorized: true, ca: PEM, checkServerIdentity: expect.any(Function) });
    expect(required.checkServerIdentity()).toBeUndefined();
    expect(postgresConfig(`${url}?sslmode=disable`).ssl).toBe(false);
    expect(postgresConfig(`${url}?sslmode=verify-full`).ssl).toEqual({ rejectUnauthorized: true });
    const verifyCa = postgresConfig(`${url}?sslmode=verify-ca&application_name=x`);
    expect(verifyCa.connectionString).toBe(`${url}?application_name=x`);
    expect(verifyCa.ssl).toMatchObject({ rejectUnauthorized: true });
    expect((verifyCa.ssl as { checkServerIdentity: () => unknown }).checkServerIdentity()).toBeUndefined();
  });

  it("rejects an unknown sslmode or scheme when the settings load", () => {
    expect(() => loadSettings({ DATABASE_URL: `${url}?sslmode=sometimes` })).toThrow(/unsupported sslmode "sometimes"/);
    expect(() => loadDatabaseSettings({ DATABASE_URL: "mysql://db.internal/x" })).toThrow(/postgresql:\/\//);
    expect(loadDatabaseSettings({ DATABASE_URL: `${url}?sslmode=require`, DATABASE_CA_CERT: pemFile() }).caCert).toBe(PEM);
  });

  it("gives the pool the TLS options and a URL without sslmode", async () => {
    const store = new PostgresStore({ databaseUrl: `${url}?sslmode=require`, caCert: PEM });
    expect(store.pool.options).toMatchObject({ connectionString: url, ssl: { rejectUnauthorized: true, ca: PEM } });
    await store.pool.end();
  });

  it("the migration entrypoint needs DATABASE_URL and refuses a bad sslmode before connecting", async () => {
    const env = { PATH: process.env.PATH ?? "" };
    const missing = await run("node_modules/.bin/tsx", ["src/migrate.ts"], { env }).catch((e: { code: number; stderr: string }) => e);
    expect(missing).toMatchObject({ code: 2 });
    const bad = await run("node_modules/.bin/tsx", ["src/migrate.ts"], { env: { ...env, DATABASE_URL: `${url}?sslmode=sometimes` } }).catch(
      (e: { code: number; stderr: string }) => e,
    );
    expect(bad).toMatchObject({ code: 1 });
    expect((bad as { stderr: string }).stderr).toContain("unsupported sslmode");
  });
});

describe("PEM values", () => {
  it("accepts PEM text or a readable file and names the variable otherwise", () => {
    expect(readPem("X_CA", undefined)).toBeUndefined();
    expect(readPem("X_CA", PEM)).toBe(PEM.trim());
    expect(readPem("X_CA", pemFile())).toBe(PEM);
    const notPem = join(mkdtempSync(join(tmpdir(), "order-saga-")), "not.pem");
    writeFileSync(notPem, "hello");
    expect(() => readPem("X_CA", notPem)).toThrow(/X_CA names .* no PEM/);
    expect(() => readPem("X_CA", "/nonexistent/x.pem")).toThrow(/X_CA must be PEM text or the path/);
  });
});
