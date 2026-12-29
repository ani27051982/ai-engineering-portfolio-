// Author: Animesh Kumar Dubey

/**
 * Settings for managed services: Kafka over TLS and SASL, rediss:// with a private CA, and the
 * sslmode in the DATABASE_URL Terraform writes. No server is contacted.
 */
import { readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { loadDatabaseSettings, postgresConfig } from '../src/db/config.js';
import { createPool } from '../src/db/pool.js';
import { loadKafkaSettings, parseKafkaSecurity } from '../src/kafka/config.js';
import { kafkaConfig } from '../src/kafka/kafkajs.js';
import { ensureTopics, topicSpecs } from '../src/kafka/topics.js';
import { createRedis } from '../src/redis/client.js';
import { loadRedisSettings, redisTls } from '../src/redis/config.js';
import { readPem } from '../src/tls.js';
import { tempDir } from './helpers.js';

const PEM = '-----BEGIN CERTIFICATE-----\nMIIBfake\n-----END CERTIFICATE-----\n';
const SECRET = 'not-a-real-password-123';

function pemFile(): string {
  const path = join(tempDir(), 'ca.pem');
  writeFileSync(path, PEM);
  return path;
}

describe('Kafka security settings', () => {
  it('defaults to PLAINTEXT with no TLS and no SASL, as before', () => {
    const s = loadKafkaSettings({});
    expect(s.security).toEqual({ protocol: 'PLAINTEXT', ssl: false });
    expect(s).toMatchObject({ partitions: 3, replicationFactor: 1 });
    const config = kafkaConfig(s);
    expect(config).toMatchObject({ clientId: 'mcp-tool-server', brokers: ['localhost:9092'], ssl: false, connectionTimeout: 3_000 });
    expect(config.sasl).toBeUndefined();
  });

  it('maps MSK SCRAM, Event Hubs PLAIN and SSL-only to kafkajs options', () => {
    const msk = loadKafkaSettings({
      KAFKA_BOOTSTRAP_SERVERS: 'b-1.example:9096,b-2.example:9096',
      KAFKA_SECURITY_PROTOCOL: 'sasl_ssl',
      KAFKA_SASL_MECHANISM: 'scram-sha-512',
      KAFKA_SASL_USERNAME: 'mcp_tool_server',
      KAFKA_SASL_PASSWORD: SECRET,
      KAFKA_REPLICATION_FACTOR: '3',
    });
    expect(msk.replicationFactor).toBe(3);
    expect(kafkaConfig(msk)).toMatchObject({
      brokers: ['b-1.example:9096', 'b-2.example:9096'],
      ssl: true,
      sasl: { mechanism: 'scram-sha-512', username: 'mcp_tool_server', password: SECRET },
    });

    const eventHubs = parseKafkaSecurity({
      KAFKA_SECURITY_PROTOCOL: 'SASL_SSL',
      KAFKA_SASL_MECHANISM: 'PLAIN',
      KAFKA_SASL_USERNAME: '$ConnectionString',
      KAFKA_SASL_PASSWORD: 'Endpoint=sb://example/;SharedAccessKeyName=k;SharedAccessKey=x',
    });
    expect(eventHubs).toMatchObject({ protocol: 'SASL_SSL', ssl: true, sasl: { mechanism: 'plain', username: '$ConnectionString' } });

    expect(parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: 'SSL', KAFKA_SASL_MECHANISM: 'PLAIN' })).toEqual({ protocol: 'SSL', ssl: true });
    expect(parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: 'SASL_PLAINTEXT', KAFKA_SASL_USERNAME: 'u', KAFKA_SASL_PASSWORD: 'p' })).toEqual({
      protocol: 'SASL_PLAINTEXT',
      ssl: false,
      sasl: { mechanism: 'plain', username: 'u', password: 'p' },
    });
  });

  it('passes a KAFKA_SSL_CA_LOCATION bundle, as a file path or PEM text, to TLS', () => {
    const fromFile = loadKafkaSettings({ KAFKA_SECURITY_PROTOCOL: 'SSL', KAFKA_SSL_CA_LOCATION: pemFile() });
    expect(kafkaConfig(fromFile).ssl).toEqual({ ca: [PEM] });
    const fromText = parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: 'SSL', KAFKA_SSL_CA_LOCATION: PEM });
    expect(fromText.ca).toBe(PEM.trim());
    expect(() => parseKafkaSecurity({ KAFKA_SSL_CA_LOCATION: PEM })).toThrow(/does not use TLS/);
    expect(() => parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: 'SSL', KAFKA_SSL_CA_LOCATION: '/nonexistent/ca.pem' })).toThrow(/KAFKA_SSL_CA_LOCATION/);
  });

  it('rejects bad protocols, mechanisms and missing credentials without echoing the password', () => {
    expect(() => parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: 'TLS' })).toThrow(/KAFKA_SECURITY_PROTOCOL must be one of/);
    expect(() => parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: 'SASL_SSL', KAFKA_SASL_MECHANISM: 'GSSAPI', KAFKA_SASL_USERNAME: 'u', KAFKA_SASL_PASSWORD: SECRET })).toThrow(
      /PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512/,
    );
    expect(() => parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: 'SASL_SSL', KAFKA_SASL_MECHANISM: 'OAUTHBEARER', KAFKA_SASL_USERNAME: 'sa@example' })).toThrow(/token provider/);
    expect(() => parseKafkaSecurity({ KAFKA_SECURITY_PROTOCOL: 'SASL_SSL', KAFKA_SASL_USERNAME: 'u' })).toThrow(/KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD/);
    expect(() => loadKafkaSettings({ KAFKA_REPLICATION_FACTOR: '0' })).toThrow(/KAFKA_REPLICATION_FACTOR/);
    for (const env of [
      { KAFKA_SECURITY_PROTOCOL: 'SASL_SSL', KAFKA_SASL_MECHANISM: 'NOPE', KAFKA_SASL_USERNAME: 'u', KAFKA_SASL_PASSWORD: SECRET },
      { KAFKA_SECURITY_PROTOCOL: 'SASL_SSL', KAFKA_SASL_PASSWORD: SECRET },
    ]) {
      try {
        parseKafkaSecurity(env);
        expect.unreachable();
      } catch (err) {
        expect((err as Error).message).not.toContain(SECRET);
      }
    }
  });
});

describe('topic creation', () => {
  it('creates only the missing topics with the configured partitions and replication factor', async () => {
    const settings = loadKafkaSettings({ KAFKA_PARTITIONS: '6', KAFKA_REPLICATION_FACTOR: '3' });
    expect(topicSpecs(settings)).toHaveLength(6);
    const calls: string[] = [];
    let created: unknown;
    const admin = {
      connect: async () => void calls.push('connect'),
      listTopics: async () => ['mcp.tool-calls', 'mcp.alerts'],
      createTopics: async (args: unknown) => {
        created = args;
        return true;
      },
      disconnect: async () => void calls.push('disconnect'),
    };
    const names = await ensureTopics(settings, admin);
    expect(names).toEqual(['mcp.tool-calls.dlq', 'mcp.incident-commands', 'mcp.incident-events', 'mcp.incident-commands.dlq']);
    expect(created).toEqual({
      waitForLeaders: true,
      topics: names.map((topic) => ({ topic, numPartitions: 6, replicationFactor: 3 })),
    });
    expect(calls).toEqual(['connect', 'disconnect']);
  });
});

describe('Redis TLS settings', () => {
  it('turns TLS on for rediss:// and adds REDIS_CA_CERT as PEM text or a file', () => {
    expect(redisTls('redis://localhost:6379/6')).toBeUndefined();
    expect(redisTls('redis://localhost:6379/6', PEM)).toBeUndefined();
    expect(redisTls('rediss://:token@cache.example:6380/6')).toEqual({});
    expect(redisTls('rediss://cache.example:6378/6', PEM)).toEqual({ ca: PEM });

    expect(loadRedisSettings({ REDIS_URL: 'redis://localhost:6379/6' })?.caCert).toBeUndefined();
    expect(loadRedisSettings({ REDIS_URL: 'rediss://cache.example:6378/6', REDIS_CA_CERT: PEM })?.caCert).toBe(PEM.trim());
    expect(loadRedisSettings({ REDIS_URL: 'rediss://cache.example:6378/6', REDIS_CA_CERT: pemFile() })?.caCert).toBe(PEM);
    expect(() => loadRedisSettings({ REDIS_URL: 'http://cache.example' })).toThrow(/redis:\/\/ or rediss:\/\//);
    expect(() => loadRedisSettings({ REDIS_URL: 'rediss://cache.example', REDIS_CA_CERT: '/nonexistent/ca.pem' })).toThrow(/REDIS_CA_CERT/);
  });

  it('gives the ioredis client the TLS options only for rediss://', () => {
    const tls = createRedis(loadRedisSettings({ REDIS_URL: 'rediss://cache.example:6380/6', REDIS_CA_CERT: PEM })!);
    expect(tls.options.tls).toEqual({ ca: PEM.trim() });
    tls.disconnect();
    const plain = createRedis(loadRedisSettings({ REDIS_URL: 'redis://localhost:6379/6' })!);
    expect(plain.options.tls).toBeUndefined();
    plain.disconnect();
  });
});

describe('Postgres sslmode', () => {
  const url = 'postgresql://mcp_tool_server_app:pw@db.internal:5432/mcp_tool_server';

  it('leaves a URL without sslmode as it is', () => {
    expect(postgresConfig(url)).toEqual({ connectionString: url });
  });

  it('maps the Terraform URL (sslmode=require) to TLS without verification unless a CA is given', () => {
    const plain = postgresConfig(`${url}?sslmode=require`);
    expect(plain).toEqual({ connectionString: url, ssl: { rejectUnauthorized: false } });
    expect(postgresConfig(`${url}?sslmode=require`, PEM).ssl).toEqual({ rejectUnauthorized: true, ca: PEM });
    expect(postgresConfig(`${url}?sslmode=disable`).ssl).toBe(false);
    expect(postgresConfig(`${url}?sslmode=verify-full`, PEM).ssl).toEqual({ rejectUnauthorized: true, ca: PEM });
    const verifyCa = postgresConfig(`${url}?sslmode=verify-ca&application_name=x`).ssl as { checkServerIdentity: () => unknown };
    expect(verifyCa).toMatchObject({ rejectUnauthorized: true });
    expect(verifyCa.checkServerIdentity()).toBeUndefined();
    expect(postgresConfig(`${url}?sslmode=verify-ca&application_name=x`).connectionString).toBe(`${url}?application_name=x`);
  });

  it('rejects an unknown sslmode or scheme when the settings load', () => {
    expect(() => loadDatabaseSettings({ DATABASE_URL: `${url}?sslmode=sometimes` })).toThrow(/unsupported sslmode "sometimes"/);
    expect(() => loadDatabaseSettings({ DATABASE_URL: 'mysql://db.internal/x' })).toThrow(/postgresql:\/\//);
    expect(loadDatabaseSettings({ DATABASE_URL: `${url}?sslmode=require`, DATABASE_CA_CERT: pemFile() })?.caCert).toBe(PEM);
  });

  it('gives the pool the TLS options and a URL without sslmode', async () => {
    const pool = createPool(loadDatabaseSettings({ DATABASE_URL: `${url}?sslmode=require` })!);
    expect(pool.options).toMatchObject({ connectionString: url, ssl: { rejectUnauthorized: false } });
    await pool.end();
  });
});

describe('PEM values', () => {
  it('accepts PEM text or a readable file and names the variable otherwise', () => {
    expect(readPem('X_CA', undefined)).toBeUndefined();
    expect(readPem('X_CA', '  ')).toBeUndefined();
    expect(readPem('X_CA', PEM)).toBe(PEM.trim());
    expect(readPem('X_CA', pemFile())).toBe(PEM);
    const notPem = join(tempDir(), 'not.pem');
    writeFileSync(notPem, 'hello');
    expect(() => readPem('X_CA', notPem)).toThrow(/X_CA names .* no PEM/);
    expect(() => readPem('X_CA', '/nonexistent/x.pem')).toThrow(/X_CA must be PEM text or the path/);
  });
});

describe('what a cloud overlay puts on the internet', () => {
  /** The locations of the nginx template, and the upstream path for a request as nginx picks it. */
  function upstreamFor(path: string): string | undefined {
    const template = readFileSync('frontend/nginx/default.conf.template', 'utf8');
    const locations = [...template.matchAll(/location (= )?(\S+) \{\n([\s\S]*?)\n {4}\}/g)].map(([, exact, prefix, body]) => ({
      exact: exact !== undefined,
      prefix: prefix!,
      target: /proxy_pass http:\/\/\$\{API_UPSTREAM\}(\S*);/.exec(body!)?.[1],
    }));
    const match =
      locations.find((l) => l.exact && l.prefix === path) ??
      locations.filter((l) => !l.exact && path.startsWith(l.prefix)).sort((a, b) => b.prefix.length - a.prefix.length)[0];
    return match?.target === undefined ? undefined : match.target + path.slice(match.prefix.length);
  }

  it('the web UI forwards the admin API, /mcp and /health, and not /metrics', () => {
    expect(upstreamFor('/api/admin/audit/verify')).toBe('/admin/audit/verify');
    expect(upstreamFor('/api/mcp')).toBe('/mcp');
    expect(upstreamFor('/api/health')).toBe('/health');
    for (const path of ['/api/metrics', '/api/', '/api/livez', '/api/healthz', '/metrics', '/']) expect(upstreamFor(path), path).toBeUndefined();
  });

  it('every ingress admits only the address ranges that are filled in', () => {
    const ingress = (cloud: string) => readFileSync(`k8s/overlays/${cloud}/ingress.yaml`, 'utf8');
    expect(ingress('aws')).toMatch(/^ {4}alb\.ingress\.kubernetes\.io\/inbound-cidrs: REPLACE_WITH_ALLOWED_CIDRS$/m);
    expect(ingress('azure')).toMatch(/^ {4}nginx\.ingress\.kubernetes\.io\/whitelist-source-range: REPLACE_WITH_ALLOWED_CIDRS$/m);
    const gcp = ingress('gcp');
    expect(gcp.match(/^kind: BackendConfig$/gm)).toHaveLength(2);
    expect(gcp.match(/^ {2}securityPolicy:\n {4}name: REPLACE_WITH_CLOUD_ARMOR_POLICY$/gm)).toHaveLength(2);
    // GKE acts on the annotation only.
    expect(gcp).toMatch(/^ {4}kubernetes\.io\/ingress\.class: "gce"$/m);
    expect(gcp).not.toMatch(/^\s*ingressClassName:/m);
  });
});
