package dev.akdubey.llmgateway.tenant;

import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/** One {@link TokenBucket} per tenant in this process (the default, and the Redis fallback).
 *
 * @author Animesh Kumar Dubey
 */
public class LocalRateLimiter implements RateLimiter {

    private final ConcurrentHashMap<String, TokenBucket> buckets = new ConcurrentHashMap<>();
    private final LongSupplier nanoClock;

    public LocalRateLimiter() {
        this(System::nanoTime);
    }

    LocalRateLimiter(LongSupplier nanoClock) {
        this.nanoClock = nanoClock;
    }

    @Override
    public long tryAcquire(Tenant tenant) {
        // The policy can change in the database while the gateway runs; the bucket then follows it.
        return buckets.compute(tenant.id(), (id, bucket) -> bucket == null
                ? new TokenBucket(tenant.requestsPerMinute(), nanoClock)
                : bucket.withLimit(tenant.requestsPerMinute())).tryAcquire();
    }
}
