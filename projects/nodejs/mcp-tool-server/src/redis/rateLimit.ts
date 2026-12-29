// Author: Animesh Kumar Dubey

/**
 * Distributed token buckets in Redis, shared by every server replica.
 *
 * One Lua script checks the client bucket and, if configured, the (client, tool) bucket, and takes a
 * token from both only when both have one, exactly like the in-memory limiter. Redis runs a script
 * atomically, so two replicas cannot both take the last token. The script reads the time from Redis
 * (TIME), so replicas with skewed clocks still refill at the same rate. Each bucket is a hash
 * {tokens, ts} whose TTL is the time to refill completely: an expired bucket and a full one are the same.
 *
 * Keys use a hash tag on the client id ({client}) so both buckets of one call map to the same slot
 * in Redis Cluster.
 *
 * When Redis cannot answer, RATE_LIMIT_REDIS_FAILURE decides (see the README, Data stores):
 *   local  (default) each replica enforces the same limits with its own in-memory buckets;
 *   open   calls are allowed without a limit;
 *   closed calls are refused with rate_limiter_unavailable.
 */
import type { Principal, RateLimitConfig } from '../clients.js';
import type { Metrics } from '../metrics.js';
import { bucketConfigs, toolLimit, type BucketLevel, type RateDecision, type RateLimit, type RateLimiter } from '../rateLimit.js';
import type { Redis } from './client.js';
import { LuaScript } from './client.js';
import type { RateLimitFailureMode } from './config.js';

export const TOKEN_BUCKET_LUA = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local n = #KEYS
local tokens = {}
for i = 1, n do
  local cap = tonumber(ARGV[2 * i - 1])
  local rate = tonumber(ARGV[2 * i])
  local h = redis.call('HMGET', KEYS[i], 'tokens', 'ts')
  local tk = tonumber(h[1])
  local ts = tonumber(h[2])
  if tk == nil or ts == nil then
    tk = cap
    ts = now
  end
  tk = math.min(cap, tk + math.max(0, now - ts) / 1000 * rate)
  if tk < 1 then
    return {0, i, math.ceil((1 - tk) / rate * 1000)}
  end
  tokens[i] = tk
end
for i = 1, n do
  local cap = tonumber(ARGV[2 * i - 1])
  local rate = tonumber(ARGV[2 * i])
  redis.call('HSET', KEYS[i], 'tokens', tostring(tokens[i] - 1), 'ts', tostring(now))
  redis.call('PEXPIRE', KEYS[i], math.ceil(cap / rate * 1000) + 1000)
end
return {1, 0, 0}
`;

/**
 * Read-only: the refilled level of each bucket, in thousandths of a token (Lua numbers become Redis
 * integers). A missing (expired) bucket is full. Writes nothing.
 */
export const BUCKET_LEVELS_LUA = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local out = {}
for i = 1, #KEYS do
  local cap = tonumber(ARGV[2 * i - 1])
  local rate = tonumber(ARGV[2 * i])
  local h = redis.call('HMGET', KEYS[i], 'tokens', 'ts')
  local tk = tonumber(h[1])
  local ts = tonumber(h[2])
  if tk == nil or ts == nil then
    tk = cap
    ts = now
  end
  tk = math.min(cap, tk + math.max(0, now - ts) / 1000 * rate)
  out[i] = math.floor(tk * 1000)
end
return out
`;

const script = new LuaScript(TOKEN_BUCKET_LUA);
const levelsScript = new LuaScript(BUCKET_LEVELS_LUA);
const FAIL_HELP = 'Rate limit checks Redis could not answer, by the fallback used';

export class RedisRateLimiter implements RateLimit {
  readonly backend = 'redis' as const;

  constructor(
    private readonly redis: Pick<Redis, 'evalsha' | 'eval'>,
    private readonly keyPrefix: string,
    private readonly defaults: RateLimitConfig,
    private readonly failure: RateLimitFailureMode,
    /** The in-memory limiter used when failure is "local". */
    private readonly local: RateLimiter,
    private readonly metrics?: Metrics,
  ) {
    for (const fallback of ['local', 'open', 'closed']) metrics?.inc('mcp_rate_limit_redis_failures_total', FAIL_HELP, { fallback }, 0);
  }

  bucketKeys(principal: Principal, tool?: string): string[] {
    const base = `${this.keyPrefix}rl:{${principal.clientId}}`;
    return toolLimit(principal, tool) ? [`${base}:client`, `${base}:tool:${tool}`] : [`${base}:client`];
  }

  async check(principal: Principal, tool?: string): Promise<RateDecision> {
    const clientCfg = principal.rateLimit ?? this.defaults;
    const toolCfg = toolLimit(principal, tool);
    const cfgs: { scope: 'client' | 'tool'; cfg: RateLimitConfig }[] = [{ scope: 'client', cfg: clientCfg }];
    if (toolCfg) cfgs.push({ scope: 'tool', cfg: toolCfg });
    let reply: unknown;
    try {
      reply = await script.run(
        this.redis,
        this.bucketKeys(principal, tool),
        cfgs.flatMap(({ cfg }) => [cfg.capacity, cfg.refillPerSecond]),
      );
    } catch (err) {
      return this.fallback(principal, tool, clientCfg, err);
    }
    const [allowed, index, wait] = reply as [number, number, number];
    if (allowed === 1) return { allowed: true };
    const refused = cfgs[index - 1] ?? cfgs[0]!;
    return { allowed: false, scope: refused.scope, retryAfterMs: Number(wait), limit: refused.cfg };
  }

  /** Bucket levels as Redis holds them; the same keys the check script uses. Errors propagate. */
  async levels(principal: Principal): Promise<BucketLevel[]> {
    const buckets = bucketConfigs(principal, this.defaults);
    const base = `${this.keyPrefix}rl:{${principal.clientId}}`;
    const keys = buckets.map((b) => (b.scope === 'client' ? `${base}:client` : `${base}:tool:${b.tool}`));
    const reply = (await levelsScript.run(
      this.redis,
      keys,
      buckets.flatMap(({ cfg }) => [cfg.capacity, cfg.refillPerSecond]),
    )) as number[];
    return buckets.map(({ scope, tool, cfg }, i) => ({
      scope,
      ...(tool ? { tool } : {}),
      capacity: cfg.capacity,
      refillPerSecond: cfg.refillPerSecond,
      tokens: Number(reply[i] ?? cfg.capacity * 1000) / 1000,
    }));
  }

  private fallback(principal: Principal, tool: string | undefined, clientCfg: RateLimitConfig, err: unknown): RateDecision {
    this.metrics?.inc('mcp_rate_limit_redis_failures_total', FAIL_HELP, { fallback: this.failure });
    if (this.failure === 'open') return { allowed: true };
    if (this.failure === 'closed') {
      return { allowed: false, scope: 'client', retryAfterMs: 1000, limit: clientCfg, unavailable: true, detail: err instanceof Error ? err.message : String(err) };
    }
    return this.local.check(principal, tool);
  }
}
