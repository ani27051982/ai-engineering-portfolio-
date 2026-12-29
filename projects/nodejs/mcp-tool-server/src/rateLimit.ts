// Author: Animesh Kumar Dubey

/** Token bucket rate limiting per client, with optional tighter buckets per (client, tool). */
import type { Principal, RateLimitConfig } from './clients.js';

export type Clock = () => number;

export class TokenBucket {
  private tokens: number;
  private updatedAt: number;

  constructor(
    readonly capacity: number,
    readonly refillPerSecond: number,
    private readonly clock: Clock,
    tokens = capacity,
  ) {
    this.tokens = tokens;
    this.updatedAt = clock();
  }

  private refill(): void {
    const now = this.clock();
    const elapsed = Math.max(0, now - this.updatedAt) / 1000;
    this.tokens = Math.min(this.capacity, this.tokens + elapsed * this.refillPerSecond);
    this.updatedAt = now;
  }

  /** Milliseconds until one token is available; 0 when one is available now. */
  waitMs(): number {
    this.refill();
    return this.tokens >= 1 ? 0 : Math.ceil(((1 - this.tokens) / this.refillPerSecond) * 1000);
  }

  /** Tokens available now, after refill (read-only apart from the refill bookkeeping). */
  level(): number {
    this.refill();
    return this.tokens;
  }

  take(): void {
    this.refill();
    this.tokens -= 1;
  }
}

export type RateDecision =
  | { allowed: true }
  | {
      allowed: false;
      scope: 'client' | 'tool';
      retryAfterMs: number;
      limit: RateLimitConfig;
      /** Set when the shared limiter could not be asked and the fallback mode is "closed". */
      unavailable?: true;
      detail?: string;
    };

/** How full one bucket is right now; a bucket nobody has used yet is full. */
export interface BucketLevel {
  scope: 'client' | 'tool';
  /** Set for a (client, tool) bucket. */
  tool?: string;
  capacity: number;
  refillPerSecond: number;
  tokens: number;
}

/** In-memory buckets (default, one process) or Redis buckets shared by every replica. */
export interface RateLimit {
  readonly backend: 'memory' | 'redis';
  /** Without a tool (an unknown or hidden one) only the client bucket is checked. */
  check(principal: Principal, tool?: string): RateDecision | Promise<RateDecision>;
  /** Current level of the principal's client bucket and of each of its tool buckets. Takes no token. */
  levels(principal: Principal): BucketLevel[] | Promise<BucketLevel[]>;
}

/** The principal's own limit for a tool. An own property: a tool called "constructor" has none. */
export function toolLimit(principal: Principal, tool: string | undefined): RateLimitConfig | undefined {
  return tool !== undefined && Object.hasOwn(principal.toolRateLimits, tool) ? principal.toolRateLimits[tool] : undefined;
}

/** The buckets a principal has: its client bucket, then one per tool with its own limit. */
export function bucketConfigs(principal: Principal, defaults: RateLimitConfig): { scope: 'client' | 'tool'; tool?: string; cfg: RateLimitConfig }[] {
  return [
    { scope: 'client', cfg: principal.rateLimit ?? defaults },
    ...Object.entries(principal.toolRateLimits).map(([tool, cfg]) => ({ scope: 'tool' as const, tool, cfg })),
  ];
}

export class RateLimiter implements RateLimit {
  readonly backend = 'memory' as const;

  private readonly buckets = new Map<string, TokenBucket>();

  constructor(
    private readonly defaults: RateLimitConfig,
    private readonly clock: Clock = Date.now,
  ) {}

  private bucket(key: string, cfg: RateLimitConfig): TokenBucket {
    const b = this.buckets.get(key);
    if (b && b.capacity === cfg.capacity && b.refillPerSecond === cfg.refillPerSecond) return b;
    // New, or its limits were changed in the clients table: the tokens left carry over.
    const next = new TokenBucket(cfg.capacity, cfg.refillPerSecond, this.clock, Math.min(b?.level() ?? cfg.capacity, cfg.capacity));
    this.buckets.set(key, next);
    return next;
  }

  levels(principal: Principal): BucketLevel[] {
    return bucketConfigs(principal, this.defaults).map(({ scope, tool, cfg }) => {
      const key = scope === 'client' ? `c:${principal.clientId}` : `t:${principal.clientId}:${tool}`;
      const bucket = this.buckets.get(key);
      return {
        scope,
        ...(tool ? { tool } : {}),
        capacity: cfg.capacity,
        refillPerSecond: cfg.refillPerSecond,
        tokens: Math.min(bucket?.level() ?? cfg.capacity, cfg.capacity),
      };
    });
  }

  /**
   * Checks the client bucket and, if configured, the tool bucket. A token is taken from both
   * only when both have one, so a call refused by the tool bucket does not drain the client bucket.
   */
  check(principal: Principal, tool?: string): RateDecision {
    const clientCfg = principal.rateLimit ?? this.defaults;
    const checks: { scope: 'client' | 'tool'; bucket: TokenBucket; cfg: RateLimitConfig }[] = [
      { scope: 'client', bucket: this.bucket(`c:${principal.clientId}`, clientCfg), cfg: clientCfg },
    ];
    const toolCfg = toolLimit(principal, tool);
    if (toolCfg) {
      checks.push({ scope: 'tool', bucket: this.bucket(`t:${principal.clientId}:${tool}`, toolCfg), cfg: toolCfg });
    }
    for (const c of checks) {
      const wait = c.bucket.waitMs();
      if (wait > 0) return { allowed: false, scope: c.scope, retryAfterMs: wait, limit: c.cfg };
    }
    for (const c of checks) c.bucket.take();
    return { allowed: true };
  }
}
