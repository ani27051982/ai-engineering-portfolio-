package dev.akdubey.llmgateway.usage;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Component;

/**
 * Per-instance usage ledger kept in memory: the most recent billable requests of each tenant (bounded) and running
 * month totals per model and provider. The audit interceptor feeds it with every usage event; non-billable and
 * unauthenticated events are ignored, as in the Postgres ledger. This is the read side when Postgres is off.
 *
 * @author Animesh Kumar Dubey
 */
@Component
public class InMemoryUsageLedger implements UsageLedgerReader {

    static final int RECORDS_PER_TENANT = 1_000;

    private final Clock clock;
    private final Map<String, TenantLedger> tenants = new ConcurrentHashMap<>();

    public InMemoryUsageLedger(Clock clock) {
        this.clock = clock;
    }

    public void record(UsageEvent event) {
        if (!event.billable() || UsageEvent.UNAUTHENTICATED.equals(event.tenantId())) {
            return;
        }
        YearMonth period = YearMonth.from(event.occurredAt().atZone(ZoneOffset.UTC));
        TenantLedger ledger = tenants.computeIfAbsent(event.tenantId(), id -> new TenantLedger());
        synchronized (ledger) {
            if (ledger.records.size() == RECORDS_PER_TENANT) {
                ledger.records.removeLast();
            }
            ledger.records.addFirst(UsageRecord.of(event));
            GroupKey key = new GroupKey(period, event.model(), event.provider(), event.providerModel());
            ledger.totals.computeIfAbsent(key, k -> new Totals()).add(event);
        }
    }

    @Override
    public List<UsageRecord> recent(String tenantId, int limit) {
        TenantLedger ledger = tenants.get(tenantId);
        if (ledger == null) {
            return List.of();
        }
        synchronized (ledger) {
            return ledger.records.stream().limit(limit).toList();
        }
    }

    @Override
    public List<UsageBreakdownRow> breakdown(String tenantId, YearMonth period) {
        TenantLedger ledger = tenants.get(tenantId);
        if (ledger == null) {
            return List.of();
        }
        List<UsageBreakdownRow> rows = new ArrayList<>();
        synchronized (ledger) {
            ledger.totals.forEach((key, t) -> {
                if (key.period().equals(period)) {
                    rows.add(new UsageBreakdownRow(key.model(), key.provider(), key.providerModel(), t.requests,
                            t.cacheHits, t.promptTokens, t.completionTokens, t.promptTokens + t.completionTokens,
                            t.costUsd));
                }
            });
        }
        rows.sort(BREAKDOWN_ORDER);
        return rows;
    }

    /** The current UTC month, for callers that do not pass one. */
    public YearMonth currentPeriod() {
        return YearMonth.now(clock.withZone(ZoneOffset.UTC));
    }

    static final Comparator<UsageBreakdownRow> BREAKDOWN_ORDER = Comparator
            .comparing(UsageBreakdownRow::costUsd, Comparator.reverseOrder())
            .thenComparing(UsageBreakdownRow::requests, Comparator.reverseOrder())
            .thenComparing(r -> Objects.toString(r.model(), ""))
            .thenComparing(r -> Objects.toString(r.providerModel(), ""));

    private record GroupKey(YearMonth period, String model, String provider, String providerModel) {
    }

    private static final class TenantLedger {
        final Deque<UsageRecord> records = new ArrayDeque<>();
        final Map<GroupKey, Totals> totals = new HashMap<>();
    }

    private static final class Totals {
        long requests;
        long cacheHits;
        long promptTokens;
        long completionTokens;
        BigDecimal costUsd = BigDecimal.ZERO;

        void add(UsageEvent e) {
            requests++;
            if (e.cacheHit()) {
                cacheHits++;
            }
            promptTokens += e.promptTokens();
            completionTokens += e.completionTokens();
            if (e.costUsd() != null) {
                costUsd = costUsd.add(e.costUsd());
            }
        }
    }
}
