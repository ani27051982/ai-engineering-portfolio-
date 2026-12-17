// Author: Animesh Kumar Dubey

/**
 * One ioredis connection per process. Commands fail fast (no offline queue, a short command timeout,
 * one retry) because every Redis use here has a fallback: the local rate limiter, Postgres for client
 * records, the Postgres unique constraint for ticket dedupe. Waiting on Redis would only add latency.
 */
import { createHash } from 'node:crypto';
import { Redis } from 'ioredis';
import { redisTls, type RedisSettings } from './config.js';

export type { Redis } from 'ioredis';

export function createRedis(settings: RedisSettings): Redis {
  const tls = redisTls(settings.url, settings.caCert);
  const redis = new Redis(settings.url, {
    ...(tls ? { tls } : {}),
    commandTimeout: settings.commandTimeoutMs,
    connectTimeout: 2_000,
    maxRetriesPerRequest: 1,
    enableOfflineQueue: false,
    // Keep reconnecting in the background, at most every 2 s.
    retryStrategy: (times) => Math.min(times * 200, 2_000),
    lazyConnect: true,
  });
  let warned = false;
  redis.on('error', (err: Error) => {
    if (!warned) console.warn(`redis: ${err.message}; falling back until it is reachable again`);
    warned = true;
  });
  redis.on('ready', () => {
    if (warned) console.warn('redis: connected again');
    warned = false;
  });
  return redis;
}

/** Connects, waiting at most `timeoutMs`. Never throws: callers run on their fallbacks until Redis is up. */
export async function connectRedis(redis: Redis, timeoutMs = 3_000): Promise<boolean> {
  if (redis.status === 'ready') return true;
  const ready = new Promise<boolean>((resolve) => {
    redis.once('ready', () => resolve(true));
  });
  if (redis.status === 'wait') redis.connect().catch(() => undefined);
  const timer = new Promise<boolean>((resolve) => setTimeout(() => resolve(false), timeoutMs).unref());
  return Promise.race([ready, timer]);
}

/** A Lua script run with EVALSHA, loaded with EVAL when the server does not have it cached. */
export class LuaScript {
  readonly sha: string;

  constructor(readonly source: string) {
    this.sha = createHash('sha1').update(source).digest('hex');
  }

  async run(redis: Pick<Redis, 'evalsha' | 'eval'>, keys: string[], args: (string | number)[]): Promise<unknown> {
    try {
      return await redis.evalsha(this.sha, keys.length, ...keys, ...args);
    } catch (err) {
      if (!(err instanceof Error) || !err.message.includes('NOSCRIPT')) throw err;
      return redis.eval(this.source, keys.length, ...keys, ...args);
    }
  }
}
