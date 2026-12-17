package dev.akdubey.regrag.cache;

import java.time.Clock;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * In-process fixed-window limiter. Old windows are dropped when the minute changes.
 *
 * @author Animesh Kumar Dubey
 */
public final class LocalRateLimiter implements RateLimiter {

    private final int perMinute;
    private final Clock clock;
    private final ConcurrentHashMap<String, AtomicInteger> counts = new ConcurrentHashMap<>();
    private volatile long window = -1;

    public LocalRateLimiter(int perMinute, Clock clock) {
        this.perMinute = perMinute;
        this.clock = clock;
    }

    @Override
    public boolean allow(String client) {
        if (perMinute <= 0) {
            return true;
        }
        long now = clock.millis() / 60_000;
        if (now != window) {
            synchronized (this) {
                if (now != window) {
                    counts.clear();
                    window = now;
                }
            }
        }
        return counts.computeIfAbsent(client, c -> new AtomicInteger()).incrementAndGet() <= perMinute;
    }
}
