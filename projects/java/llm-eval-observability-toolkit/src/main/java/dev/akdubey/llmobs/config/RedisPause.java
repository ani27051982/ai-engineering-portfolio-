package dev.akdubey.llmobs.config;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Leaves Redis alone for a few seconds after it failed. A Redis that hangs costs every request the full command
 * timeout; with the pause it costs one request in a while, and the others use the local fallback at once.
 *
 * @author Animesh Kumar Dubey
 */
public final class RedisPause {

    private static final long PAUSE_NANOS = Duration.ofSeconds(5).toNanos();

    private final LongSupplier nanoClock;
    private final AtomicLong until;

    public RedisPause() {
        this(System::nanoTime);
    }

    public RedisPause(LongSupplier nanoClock) {
        this.nanoClock = nanoClock;
        this.until = new AtomicLong(nanoClock.getAsLong());
    }

    public boolean active() {
        return nanoClock.getAsLong() - until.get() < 0;
    }

    public void failed() {
        until.set(nanoClock.getAsLong() + PAUSE_NANOS);
    }
}
