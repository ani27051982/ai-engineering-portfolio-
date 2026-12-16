/** Redis settings. Redis is used only when REDIS_URL is set; otherwise the in-memory limiter is used. */
import { boolEnv } from '../db/config.js';

export const RATE_LIMIT_FAILURE_MODES = ['local', 'open', 'closed'] as const;
export type RateLimitFailureMode = (typeof RATE_LIMIT_FAILURE_MODES)[number];

export interface RedisSettings {
  url: string;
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
  const failure = (env.RATE_LIMIT_REDIS_FAILURE?.trim() || 'local') as RateLimitFailureMode;
  if (!RATE_LIMIT_FAILURE_MODES.includes(failure)) {
    throw new Error(`RATE_LIMIT_REDIS_FAILURE must be one of ${RATE_LIMIT_FAILURE_MODES.join(', ')}, got "${failure}"`);
  }
  return {
    url,
    keyPrefix: env.REDIS_KEY_PREFIX ?? 'mcp:',
    commandTimeoutMs: positiveInt(env, 'REDIS_COMMAND_TIMEOUT_MS', 250),
    clientCacheTtlSeconds: positiveInt(env, 'CLIENT_CACHE_TTL_SECONDS', 60),
    ticketDedupeTtlSeconds: positiveInt(env, 'TICKET_DEDUPE_TTL_SECONDS', 7 * 24 * 3600),
    rateLimitFailure: failure,
    clientCache: boolEnv(env, 'CLIENT_CACHE_ENABLED', true),
  };
}
