// Author: Animesh Kumar Dubey

/** Redis settings. Redis is used only when REDIS_URL is set; otherwise the in-memory limiter is used. */
import type { ConnectionOptions } from 'node:tls';
import { boolEnv } from '../db/config.js';
import { readPem } from '../tls.js';

export const RATE_LIMIT_FAILURE_MODES = ['local', 'open', 'closed'] as const;
export type RateLimitFailureMode = (typeof RATE_LIMIT_FAILURE_MODES)[number];

export interface RedisSettings {
  /** redis://host:6379/N, or rediss:// for TLS (ElastiCache in-transit encryption, Azure Cache on 6380, Memorystore). */
  url: string;
  /** CA (PEM) for a server certificate outside the system trust store, from REDIS_CA_CERT (PEM text or a file path). */
  caCert?: string;
  /** Prepended to every key, so several projects or test runs can share one logical database. */
  keyPrefix: string;
  /** A Redis command slower than this fails, and the caller takes its fallback path. */
  commandTimeoutMs: number;
  /** How long an authenticated client record is cached. */
  clientCacheTtlSeconds: number;
  /** How long the ticket worker remembers a handled request id. */
  ticketDedupeTtlSeconds: number;
  /** What the rate limiter does when Redis cannot answer. */
  rateLimitFailure: RateLimitFailureMode;
  /** Cache authenticated client records in Redis (only with Postgres clients). */
  clientCache: boolean;
}

function positiveInt(env: NodeJS.ProcessEnv, name: string, fallback: number): number {
  const raw = env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isInteger(value) || value <= 0) throw new Error(`${name} must be a positive integer, got "${raw}"`);
  return value;
}

export function loadRedisSettings(env: NodeJS.ProcessEnv = process.env): RedisSettings | undefined {
  const url = env.REDIS_URL?.trim();
  if (!url) return undefined;
  if (!/^rediss?:\/\//.test(url)) throw new Error('REDIS_URL must start with redis:// or rediss:// (TLS)');
  const caCert = readPem('REDIS_CA_CERT', env.REDIS_CA_CERT);
  const failure = (env.RATE_LIMIT_REDIS_FAILURE?.trim() || 'local') as RateLimitFailureMode;
  if (!RATE_LIMIT_FAILURE_MODES.includes(failure)) {
    throw new Error(`RATE_LIMIT_REDIS_FAILURE must be one of ${RATE_LIMIT_FAILURE_MODES.join(', ')}, got "${failure}"`);
  }
  return {
    url,
    ...(caCert ? { caCert } : {}),
    keyPrefix: env.REDIS_KEY_PREFIX ?? 'mcp:',
    commandTimeoutMs: positiveInt(env, 'REDIS_COMMAND_TIMEOUT_MS', 250),
    clientCacheTtlSeconds: positiveInt(env, 'CLIENT_CACHE_TTL_SECONDS', 60),
    ticketDedupeTtlSeconds: positiveInt(env, 'TICKET_DEDUPE_TTL_SECONDS', 7 * 24 * 3600),
    rateLimitFailure: failure,
    clientCache: boolEnv(env, 'CLIENT_CACHE_ENABLED', true),
  };
}

/**
 * ioredis TLS options: rediss:// turns TLS on with the system trust store, plus REDIS_CA_CERT when
 * it is set (Memorystore's server CA). redis:// stays plaintext and ignores the CA.
 */
export function redisTls(url: string, caCert?: string): ConnectionOptions | undefined {
  if (!url.startsWith('rediss://')) return undefined;
  return caCert ? { ca: caCert } : {};
}
