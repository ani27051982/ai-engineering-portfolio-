package dev.akdubey.llmobs.store;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * The probe behind /readyz and /metrics answers in time when the store hangs.
 *
 * @author Animesh Kumar Dubey
 */
class BoundedProbeTest {

    @Test
    void aHangingStoreCostsTheLimitAndNoSecondQuestion() {
        CountDownLatch hang = new CountDownLatch(1);
        AtomicInteger asked = new AtomicInteger();
        BoundedProbe<Long> pending = new BoundedProbe<>(() -> {
            if (asked.incrementAndGet() > 1) {
                try {
                    hang.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return 7L;
        }, 0L);
        assertThat(pending.get()).isEqualTo(7);
        long start = System.nanoTime();
        assertThat(pending.get()).as("the last known answer").isEqualTo(7);
        assertThat(pending.get(-1L)).as("the caller's answer for no answer").isEqualTo(-1);
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(BoundedProbe.LIMIT.multipliedBy(3));
        assertThat(asked.get()).isEqualTo(2);
        hang.countDown();
    }

    @Test
    void aFailingStoreGivesTheOtherAnswer() {
        BoundedProbe<Boolean> up = new BoundedProbe<>(() -> {
            throw new IllegalStateException("down");
        }, false);
        assertThat(up.get(false)).isFalse();
    }
}
