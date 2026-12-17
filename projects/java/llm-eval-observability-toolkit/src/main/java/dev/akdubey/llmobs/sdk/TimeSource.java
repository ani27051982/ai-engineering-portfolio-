package dev.akdubey.llmobs.sdk;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Where span timestamps come from, in Unix epoch nanoseconds. Production code uses {@link #system()}; offline
 * dataset runs and the demo traffic generator use a {@link Simulated} clock that the offline stand-in model
 * advances by its simulated latency, so their spans, metrics and alerts are deterministic.
 *
 * @author Animesh Kumar Dubey
 */
public interface TimeSource {

    long nowNanos();

    /** Wall clock time. */
    static TimeSource system() {
        return () -> {
            Instant now = Instant.now();
            return now.getEpochSecond() * 1_000_000_000L + now.getNano();
        };
    }

    static long toNanos(Instant instant) {
        return instant.getEpochSecond() * 1_000_000_000L + instant.getNano();
    }

    static Instant toInstant(long epochNanos) {
        return Instant.ofEpochSecond(Math.floorDiv(epochNanos, 1_000_000_000L), Math.floorMod(epochNanos, 1_000_000_000L));
    }

    /** A clock that only moves when told to. Thread safe. */
    final class Simulated implements TimeSource {
        private final AtomicLong nanos;

        public Simulated(Instant start) {
            this.nanos = new AtomicLong(toNanos(start));
        }

        @Override
        public long nowNanos() {
            return nanos.get();
        }

        public void advance(Duration by) {
            if (by.isNegative()) {
                throw new IllegalArgumentException("time cannot go backwards");
            }
            nanos.addAndGet(by.toNanos());
        }

        /** Moves to {@code instant} if it is later than now. */
        public void advanceTo(Instant instant) {
            long target = toNanos(instant);
            nanos.accumulateAndGet(target, Math::max);
        }

        public Instant now() {
            return toInstant(nanos.get());
        }
    }
}
