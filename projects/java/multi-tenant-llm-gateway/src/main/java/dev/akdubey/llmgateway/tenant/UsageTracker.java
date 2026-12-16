package dev.akdubey.llmgateway.tenant;

import java.time.Clock;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Component;

/** Per-tenant, per-calendar-month (UTC) usage counters held in memory. */
@Component
public class UsageTracker {

    private final Clock clock;
    private final ConcurrentHashMap<String, Counters> counters = new ConcurrentHashMap<>();

    public UsageTracker(Clock clock) {
        this.clock = clock;
    }

    public YearMonth currentPeriod() {
        return YearMonth.now(clock.withZone(ZoneOffset.UTC));
    }

    public long tokensUsed(String tenantId) {
        return countersFor(tenantId).totalTokens();
    }

    public void recordRequest(String tenantId, boolean cacheHit, long promptTokens, long completionTokens) {
        Counters c = countersFor(tenantId);
        c.requests.incrementAndGet();
        if (cacheHit) {
            c.cacheHits.incrementAndGet();
        }
        c.promptTokens.addAndGet(promptTokens);
        c.completionTokens.addAndGet(completionTokens);
    }

    public Snapshot snapshot(String tenantId) {
        Counters c = countersFor(tenantId);
        return new Snapshot(c.period, c.requests.get(), c.cacheHits.get(), c.promptTokens.get(), c.completionTokens.get());
    }

    private Counters countersFor(String tenantId) {
        YearMonth period = currentPeriod();
        return counters.compute(tenantId, (id, existing) ->
                existing == null || !existing.period.equals(period) ? new Counters(period) : existing);
    }

    public record Snapshot(YearMonth period, long requests, long cacheHits, long promptTokens, long completionTokens) {
        public long totalTokens() {
            return promptTokens + completionTokens;
        }
    }

    private static final class Counters {
        final YearMonth period;
        final AtomicLong requests = new AtomicLong();
        final AtomicLong cacheHits = new AtomicLong();
        final AtomicLong promptTokens = new AtomicLong();
        final AtomicLong completionTokens = new AtomicLong();

        Counters(YearMonth period) {
            this.period = period;
        }

        long totalTokens() {
            return promptTokens.get() + completionTokens.get();
        }
    }
}
