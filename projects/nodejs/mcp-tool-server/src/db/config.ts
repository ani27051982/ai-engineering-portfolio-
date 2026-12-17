// Author: Animesh Kumar Dubey

/** Postgres settings. Postgres is used only when DATABASE_URL is set; otherwise files and memory are used. */
import type { ConnectionOptions } from 'node:tls';
import { readPem } from '../tls.js';

export interface DatabaseSettings {
  url: string;
  /** CA bundle (PEM) that verifies the server certificate, from DATABASE_CA_CERT (PEM text or a file path). */
  caCert?: string;
  /** Schema for every table (search_path); tests use one schema per run. */
  schema: string;
  poolMax: number;
  /** Run pending migrations when the server starts (node-pg-migrate takes an advisory lock). */
  migrateOnStart: boolean;
}

function positiveInt(env: NodeJS.ProcessEnv, name: string, fallback: number): number {
  const raw = env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isInteger(value) || value <= 0) throw new Error(`${name} must be a positive integer, got "${raw}"`);
  return value;
}

export function boolEnv(env: NodeJS.ProcessEnv, name: string, fallback: boolean): boolean {
  const raw = (env[name] ?? '').trim().toLowerCase();
  if (raw === '') return fallback;
  if (raw === 'true' || raw === '1' || raw === 'yes') return true;
  if (raw === 'false' || raw === '0' || raw === 'no') return false;
  throw new Error(`${name} must be true or false, got "${env[name]}"`);
}

export function loadDatabaseSettings(env: NodeJS.ProcessEnv = process.env): DatabaseSettings | undefined {
  const url = env.DATABASE_URL?.trim();
  if (!url) return undefined;
  const schema = env.DATABASE_SCHEMA?.trim() || 'public';
  if (!/^[a-z_][a-z0-9_]{0,62}$/.test(schema)) throw new Error(`DATABASE_SCHEMA must be a lowercase identifier, got "${schema}"`);
  const caCert = readPem('DATABASE_CA_CERT', env.DATABASE_CA_CERT);
  postgresConfig(url, caCert); // rejects an unknown sslmode at start, not on the first query
  return {
    url,
    ...(caCert ? { caCert } : {}),
    schema,
    poolMax: positiveInt(env, 'DATABASE_POOL_MAX', 10),
    migrateOnStart: boolEnv(env, 'DB_MIGRATE_ON_START', true),
  };
}

export interface PostgresConnection {
  connectionString: string;
  ssl?: false | ConnectionOptions;
}

/**
 * pg options from DATABASE_URL with libpq's sslmode semantics, so the URL Terraform writes
 * (postgresql://user:pass@host:5432/db?sslmode=require) works against RDS, Azure Flexible Server and
 * Cloud SQL. pg on its own treats sslmode=require as verify-full, which fails without the provider's
 * CA bundle, so sslmode is taken out of the URL and mapped here: disable turns TLS off; allow, prefer,
 * require and no-verify encrypt and verify the chain only when DATABASE_CA_CERT is set; verify-ca
 * checks the chain but not the host name; verify-full checks both. No sslmode keeps pg's default
 * (no TLS), as before.
 */
export function postgresConfig(url: string, caCert?: string): PostgresConnection {
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    throw new Error('DATABASE_URL is not a valid URL (expected postgresql://user:password@host:5432/database)');
  }
  if (parsed.protocol !== 'postgresql:' && parsed.protocol !== 'postgres:') {
    throw new Error(`DATABASE_URL must start with postgresql:// or postgres://, got "${parsed.protocol}//"`);
  }
  const mode = parsed.searchParams.get('sslmode')?.toLowerCase();
  if (mode === undefined) return { connectionString: url };
  parsed.searchParams.delete('sslmode');
  const connectionString = parsed.toString();
  const ca = caCert ? { ca: caCert } : {};
  switch (mode) {
    case 'disable':
      return { connectionString, ssl: false };
    case 'allow':
    case 'prefer':
    case 'require':
    case 'no-verify':
      return { connectionString, ssl: { rejectUnauthorized: Boolean(caCert), ...ca } };
    case 'verify-ca':
      return { connectionString, ssl: { rejectUnauthorized: true, checkServerIdentity: () => undefined, ...ca } };
    case 'verify-full':
      return { connectionString, ssl: { rejectUnauthorized: true, ...ca } };
    default:
      throw new Error(`DATABASE_URL has an unsupported sslmode "${mode}" (disable, allow, prefer, require, verify-ca or verify-full)`);
  }
}
