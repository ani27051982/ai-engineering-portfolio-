package dev.akdubey.llmobs.ingest;

import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * In-process token bucket per API key: {@code burst} batches at once, refilled at {@code ratePerSecond}. Used
 * without Redis, and as the fallback when Redis does not answer (the limit then becomes per replica).
 *
 * @author Animesh Kumar Dubey
 */
public final class LocalRateLimiter implements RateLimiter {

    private final double ratePerSecond;
    private final int burst;
    private final LongSupplier nanoClock;
    private final ConcurrentHashMap<String, Bucket> buckets = new ConcurrentHashMap<>();

    public LocalRateLimiter(double ratePerSecond, int burst, LongSupplier nanoClock) {
        this.ratePerSecond = ratePerSecond;
        this.burst = burst;
        this.nanoClock = nanoClock;
    }

    public LocalRateLimiter(double ratePerSecond, int burst) {
        this(ratePerSecond, burst, System::nanoTime);
    }

    @Override
    public long tryAcquire(String apiKey) {
        return buckets.computeIfAbsent(apiKey, k -> new Bucket()).tryAcquire();
    }

    private final class Bucket {
        private double tokens = burst;
        private long last = nanoClock.getAsLong();

        synchronized long tryAcquire() {
            long now = nanoClock.getAsLong();
            tokens = Math.min(burst, tokens + Math.max(0, now - last) / 1e9 * ratePerSecond);
            last = now;
            if (tokens >= 1) {
                tokens -= 1;
                return 0;
            }
            return Math.max(1, (long) Math.ceil((1 - tokens) / ratePerSecond));
        }
    }
}
