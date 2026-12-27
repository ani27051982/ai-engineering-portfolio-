package dev.akdubey.llmgateway.tenant;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** The in-process rate limiter follows a policy that changes while the gateway runs.
 *
 * @author Animesh Kumar Dubey
 */
class LocalRateLimiterTest {

    private final AtomicLong now = new AtomicLong();
    private final LocalRateLimiter limiter = new LocalRateLimiter(now::get);

    private long tryAcquire(int requestsPerMinute) {
        return limiter.tryAcquire(new Tenant("alpha", Set.of("fast"), requestsPerMinute, 100, Set.of()));
    }

    @Test
    void raisedLimitRefillsAtTheNewRate() {
        assertThat(tryAcquire(2)).isZero();
        assertThat(tryAcquire(2)).isZero();
        assertThat(tryAcquire(2)).isEqualTo(30);
        // No fresh quota for a policy change, as with Redis, but the next token now comes after 6 s, not 30 s.
        assertThat(tryAcquire(10)).isEqualTo(6);
        now.addAndGet(TimeUnit.SECONDS.toNanos(6));
        assertThat(tryAcquire(10)).isZero();
    }

    @Test
    void loweredLimitCapsTheTokensThatAreLeft() {
        assertThat(tryAcquire(10)).isZero();
        assertThat(tryAcquire(2)).isZero();
        assertThat(tryAcquire(2)).isZero();
        assertThat(tryAcquire(2)).isPositive();
    }
}
