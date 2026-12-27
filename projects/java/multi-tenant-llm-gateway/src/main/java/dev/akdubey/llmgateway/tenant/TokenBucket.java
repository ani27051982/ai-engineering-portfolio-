package dev.akdubey.llmgateway.tenant;

import java.util.function.LongSupplier;

/**
 * Classic token bucket. Capacity equals the per-minute quota and the bucket
 * refills continuously at {@code capacity / 60} tokens per second, so short
 * bursts up to the quota are allowed while the sustained rate is capped.
 *
 * @author Animesh Kumar Dubey
 */
public final class TokenBucket {

    private final int requestsPerMinute;
    private final double capacity;
    private final double refillPerNano;
    private final LongSupplier nanoClock;
    private double tokens;
    private long lastRefill;

    public TokenBucket(int requestsPerMinute, LongSupplier nanoClock) {
        this.requestsPerMinute = requestsPerMinute;
        this.capacity = requestsPerMinute;
        this.refillPerNano = requestsPerMinute / 60_000_000_000.0;
        this.nanoClock = nanoClock;
        this.tokens = capacity;
        this.lastRefill = nanoClock.getAsLong();
    }

    /**
     * Attempts to take one token.
     *
     * @return 0 when acquired, otherwise the number of whole seconds until a token is available
     */
    public synchronized long tryAcquire() {
        refill();
        if (tokens >= 1.0) {
            tokens -= 1.0;
            return 0;
        }
        double missing = 1.0 - tokens;
        double nanosUntilToken = missing / refillPerNano;
        return Math.max(1, (long) Math.ceil(nanosUntilToken / 1_000_000_000.0));
    }

    /**
     * This bucket, or a new one when the limit has changed. The tokens left carry over up to the new
     * capacity, as in {@code redis/token_bucket.lua}, so a policy change is not a fresh quota.
     */
    synchronized TokenBucket withLimit(int newRequestsPerMinute) {
        if (newRequestsPerMinute == requestsPerMinute) {
            return this;
        }
        refill();
        TokenBucket next = new TokenBucket(newRequestsPerMinute, nanoClock);
        next.tokens = Math.min(next.capacity, tokens);
        return next;
    }

    private void refill() {
        long now = nanoClock.getAsLong();
        long elapsed = now - lastRefill;
        if (elapsed > 0) {
            tokens = Math.min(capacity, tokens + elapsed * refillPerNano);
            lastRefill = now;
        }
    }
}
