// Tests for the token bucket rate limiter: burst, refill, per-tool buckets and
// client isolation.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';
import { ClientRegistry } from '../src/clients.js';
import { RateLimiter } from '../src/rateLimit.js';
import { OPS_KEY, READER_KEY, testClients } from './helpers.js';

function setup() {
  let now = 0;
  const registry = new ClientRegistry(
    testClients({
      reader: { rateLimit: { capacity: 3, refillPerSecond: 1 } },
      ops: { toolRateLimits: { summarize_incident: { capacity: 2, refillPerSecond: 0.1 } } },
    }),
  );
  const limiter = new RateLimiter({ capacity: 5, refillPerSecond: 1 }, () => now);
  return {
    limiter,
    reader: registry.authenticate(READER_KEY)!,
    ops: registry.authenticate(OPS_KEY)!,
    advance: (ms: number) => {
      now += ms;
    },
  };
}

describe('token bucket rate limiter', () => {
  it('allows the burst capacity, then refuses with a retry delay', () => {
    const { limiter, reader } = setup();
    for (let i = 0; i < 3; i++) expect(limiter.check(reader, 'query_metrics').allowed).toBe(true);
    const refused = limiter.check(reader, 'query_metrics');
    expect(refused).toMatchObject({ allowed: false, scope: 'client', retryAfterMs: 1000 });
  });

  it('refills at the configured rate', () => {
    const { limiter, reader, advance } = setup();
    for (let i = 0; i < 3; i++) limiter.check(reader, 'query_metrics');
    advance(500);
    expect(limiter.check(reader, 'query_metrics')).toMatchObject({ allowed: false, retryAfterMs: 500 });
    advance(500);
    expect(limiter.check(reader, 'query_metrics').allowed).toBe(true);
  });

  it('applies a per-tool bucket without draining the client bucket', () => {
    const { limiter, ops } = setup();
    expect(limiter.check(ops, 'summarize_incident').allowed).toBe(true);
    expect(limiter.check(ops, 'summarize_incident').allowed).toBe(true);
    expect(limiter.check(ops, 'summarize_incident')).toMatchObject({ allowed: false, scope: 'tool', retryAfterMs: 10_000 });
    // 2 of 5 client tokens used: three other calls still fit.
    for (let i = 0; i < 3; i++) expect(limiter.check(ops, 'get_service_status').allowed).toBe(true);
    expect(limiter.check(ops, 'get_service_status')).toMatchObject({ allowed: false, scope: 'client' });
  });

  it('keeps clients independent', () => {
    const { limiter, reader, ops } = setup();
    for (let i = 0; i < 3; i++) limiter.check(reader, 'search_runbooks');
    expect(limiter.check(reader, 'search_runbooks').allowed).toBe(false);
    expect(limiter.check(ops, 'search_runbooks').allowed).toBe(true);
  });
});
