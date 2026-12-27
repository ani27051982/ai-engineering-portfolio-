package dev.akdubey.ledger.idempotency;

import java.time.Duration;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Keeps the lock of a running request fresh. While {@link Beat} is open, {@code renew} runs every sixth of the lock
 * timeout on a thread (and database connection) of its own, so only a request whose process died, or that lost the
 * database for a whole timeout, looks stale. The renewals end after {@link #MAX_TIMEOUTS} lock timeouts: they prove
 * that the process lives, not that the request gets on, and one that hangs must not keep its key from every retry.
 * A request that ends sooner than the first renewal costs one scheduled task that never runs.
 *
 * @author Animesh Kumar Dubey
 */
final class LockHeartbeat {

    private static final Logger log = LoggerFactory.getLogger(LockHeartbeat.class);
    private static final int BEATS_PER_TIMEOUT = 6;
    /** 5 minutes with the default lock timeout of 30 s, far above the 60 s the proxies wait for an answer. */
    private static final int MAX_TIMEOUTS = 10;

    private final ScheduledThreadPoolExecutor timer;
    private final long intervalMillis;
    private final long maxNanos;

    /** Stops the renewals; a renewal already under way may still finish. */
    interface Beat extends AutoCloseable {
        @Override
        void close();
    }

    LockHeartbeat(Duration lockTimeout) {
        this.intervalMillis = Math.max(1, lockTimeout.toMillis() / BEATS_PER_TIMEOUT);
        this.maxNanos = lockTimeout.multipliedBy(MAX_TIMEOUTS).toNanos();
        this.timer = new ScheduledThreadPoolExecutor(1, Thread.ofPlatform().daemon().name("idempotency-heartbeat")
                .factory());
        timer.setRemoveOnCancelPolicy(true);
        timer.setKeepAliveTime(30, TimeUnit.SECONDS);
        timer.allowCoreThreadTimeOut(true);
    }

    /** Runs {@code renew} until it returns false (the key is no longer ours), the time is up or the beat is closed. */
    Beat start(String what, BooleanSupplier renew) {
        AtomicBoolean busy = new AtomicBoolean();
        AtomicBoolean done = new AtomicBoolean();
        long started = System.nanoTime();
        // The timer thread only starts the work: a renewal that waits for a row or a connection delays no other key.
        ScheduledFuture<?> beat = timer.scheduleAtFixedRate(() -> {
            if (System.nanoTime() - started > maxNanos && done.compareAndSet(false, true)) {
                log.warn("{} still runs after {} ms: its lock is no longer renewed, so a retry can take the key over",
                        what, maxNanos / 1_000_000);
            }
            if (!done.get() && busy.compareAndSet(false, true)) {
                Thread.startVirtualThread(() -> {
                    try {
                        if (!done.get() && !renew.getAsBoolean()) {
                            done.set(true);
                        }
                    } catch (RuntimeException e) {
                        log.warn("Could not renew the lock of {}, trying again: {}", what, e.toString());
                    } finally {
                        busy.set(false);
                    }
                });
            }
        }, intervalMillis, intervalMillis, TimeUnit.MILLISECONDS);
        return () -> {
            done.set(true);
            beat.cancel(false);
        };
    }
}
