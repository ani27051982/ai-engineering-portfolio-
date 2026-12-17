package dev.akdubey.llmgateway.tenant;

import java.util.concurrent.ConcurrentHashMap;

/** One {@link TokenBucket} per tenant in this process (the default, and the Redis fallback).
 *
 * @author Animesh Kumar Dubey
 */
public class LocalRateLimiter implements RateLimiter {

    private final ConcurrentHashMap<String, TokenBucket> buckets = new ConcurrentHashMap<>();

    @Override
    public long tryAcquire(Tenant tenant) {
        return buckets.computeIfAbsent(tenant.id(),
                id -> new TokenBucket(tenant.requestsPerMinute(), System::nanoTime)).tryAcquire();
    }
}
