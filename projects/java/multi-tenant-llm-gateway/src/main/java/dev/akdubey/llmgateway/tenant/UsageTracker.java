package dev.akdubey.llmgateway.tenant;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Component;

/**
 * Per-tenant, per-calendar-month (UTC) usage counters held in memory. Always kept, so each
 * instance knows its own traffic; with Postgres the month view in {@code /v1/usage} comes from
 * the {@code usage_daily} table instead (see {@link UsageReader}).
 *
 * @author Animesh Kumar Dubey
 */
@Component
public class UsageTracker implements UsageReader {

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
        recordRequest(tenantId, cacheHit, promptTokens, completionTokens, BigDecimal.ZERO);
    }

    public void recordRequest(String tenantId, boolean cacheHit, long promptTokens, long completionTokens,
                              BigDecimal costUsd) {
        Counters c = countersFor(tenantId);
        synchronized (c) {
            c.costUsd = c.costUsd.add(costUsd);
        }
        c.requests.incrementAndGet();
        if (cacheHit) {
            c.cacheHits.incrementAndGet();
        }
        c.promptTokens.addAndGet(promptTokens);
        c.completionTokens.addAndGet(completionTokens);
    }

    @Override
    public Snapshot snapshot(String tenantId) {
        Counters c = countersFor(tenantId);
        BigDecimal cost;
        synchronized (c) {
            cost = c.costUsd;
        }
        return new Snapshot(c.period, c.requests.get(), c.cacheHits.get(), c.promptTokens.get(),
                c.completionTokens.get(), cost);
    }

    private Counters countersFor(String tenantId) {
        YearMonth period = currentPeriod();
        return counters.compute(tenantId, (id, existing) ->
                existing == null || !existing.period.equals(period) ? new Counters(period) : existing);
    }

    public record Snapshot(YearMonth period, long requests, long cacheHits, long promptTokens, long completionTokens,
                           BigDecimal costUsd) {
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
        BigDecimal costUsd = BigDecimal.ZERO;

        Counters(YearMonth period) {
            this.period = period;
        }

        long totalTokens() {
            return promptTokens.get() + completionTokens.get();
        }
    }
}
