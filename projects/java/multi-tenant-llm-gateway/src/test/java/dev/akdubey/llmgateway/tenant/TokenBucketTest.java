package dev.akdubey.llmgateway.tenant;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * Tests for the token-bucket rate limiter, including burst capacity, refill and
 * retry-after.
 *
 * @author Animesh Kumar Dubey
 */
class TokenBucketTest {

    @Test
    void allowsBurstUpToCapacityThenRefillsOverTime() {
        AtomicLong now = new AtomicLong();
        TokenBucket bucket = new TokenBucket(60, now::get);

        for (int i = 0; i < 60; i++) {
            assertThat(bucket.tryAcquire()).isZero();
        }
        assertThat(bucket.tryAcquire()).isEqualTo(1);

        now.addAndGet(TimeUnit.SECONDS.toNanos(1));
        assertThat(bucket.tryAcquire()).isZero();
        assertThat(bucket.tryAcquire()).isPositive();
    }

    @Test
    void retryAfterReflectsRefillRate() {
        AtomicLong now = new AtomicLong();
        TokenBucket bucket = new TokenBucket(2, now::get);
        bucket.tryAcquire();
        bucket.tryAcquire();
        assertThat(bucket.tryAcquire()).isEqualTo(30);
    }
}
