package dev.akdubey.llmgateway.usage;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.YearMonth;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;

/**
 * Tests for the in-memory usage ledger: recent records, filtering and monthly
 * breakdowns.
 *
 * @author Animesh Kumar Dubey
 */
class InMemoryUsageLedgerTest {

    private static final Instant NOW = Instant.parse("2026-12-16T10:00:00Z");
    private final InMemoryUsageLedger ledger = new InMemoryUsageLedger(Clock.fixed(NOW, ZoneOffset.UTC));

    private static UsageEvent event(String id, String tenant, Instant at, String model, String providerModel,
                                    boolean cacheHit, boolean billable, long prompt, long completion, String cost) {
        return new UsageEvent(UsageEvent.SCHEMA_VERSION, id, at, tenant, "POST", "/v1/chat", billable ? 200 : 403, 3,
                model, "echo", providerModel, cacheHit, billable, prompt, completion, prompt + completion,
                new BigDecimal(cost));
    }

    @Test
    void keepsRecentBillableRequestsNewestFirstPerTenant() {
        ledger.record(event("r1", "a", NOW, "fast", "echo-fast", false, true, 10, 5, "0.001"));
        ledger.record(event("r2", "b", NOW, "fast", "echo-fast", false, true, 10, 5, "0.001"));
        ledger.record(event("r3", "a", NOW, "fast", "echo-fast", true, true, 0, 0, "0"));

        assertThat(ledger.recent("a", 10)).extracting(UsageRecord::requestId).containsExactly("r3", "r1");
        assertThat(ledger.recent("a", 1)).extracting(UsageRecord::requestId).containsExactly("r3");
        assertThat(ledger.recent("c", 10)).isEmpty();
        assertThat(ledger.recent("a", 10).get(1).totalTokens()).isEqualTo(15);
    }

    @Test
    void ignoresRejectedAndUnauthenticatedRequests() {
        ledger.record(event("x1", "a", NOW, "smart", null, false, false, 0, 0, "0"));
        ledger.record(event("x2", UsageEvent.UNAUTHENTICATED, NOW, null, null, false, true, 0, 0, "0"));

        assertThat(ledger.recent("a", 10)).isEmpty();
        assertThat(ledger.recent(UsageEvent.UNAUTHENTICATED, 10)).isEmpty();
        assertThat(ledger.breakdown("a", YearMonth.of(2026, 12))).isEmpty();
    }

    @Test
    void breakdownSumsPerModelAndProviderModelForTheRequestedMonthOnly() {
        ledger.record(event("b1", "a", NOW, "fast", "echo-fast", false, true, 10, 5, "0.0010"));
        ledger.record(event("b2", "a", NOW, "fast", "echo-fast", true, true, 0, 0, "0"));
        ledger.record(event("b3", "a", NOW, "smart", "echo-smart", false, true, 100, 50, "0.0200"));
        ledger.record(event("b4", "a", Instant.parse("2026-11-30T23:59:59Z"), "fast", "echo-fast", false, true,
                7, 7, "0.5"));

        var rows = ledger.breakdown("a", YearMonth.of(2026, 12));
        assertThat(rows).hasSize(2);
        assertThat(rows.get(0).model()).isEqualTo("smart"); // highest cost first
        assertThat(rows.get(1)).satisfies(r -> {
            assertThat(r.providerModel()).isEqualTo("echo-fast");
            assertThat(r.requests()).isEqualTo(2);
            assertThat(r.cacheHits()).isEqualTo(1);
            assertThat(r.totalTokens()).isEqualTo(15);
            assertThat(r.costUsd()).isEqualByComparingTo("0.001");
        });
        assertThat(ledger.breakdown("a", YearMonth.of(2026, 11))).singleElement()
                .satisfies(r -> assertThat(r.costUsd()).isEqualByComparingTo("0.5"));
        assertThat(ledger.currentPeriod()).isEqualTo(YearMonth.of(2026, 12));
    }

    @Test
    void recentRecordsAreBoundedButTotalsStayComplete() {
        int n = InMemoryUsageLedger.RECORDS_PER_TENANT + 5;
        for (int i = 0; i < n; i++) {
            ledger.record(event("q" + i, "a", NOW, "fast", "echo-fast", false, true, 1, 1, "0"));
        }
        assertThat(ledger.recent("a", 5000)).hasSize(InMemoryUsageLedger.RECORDS_PER_TENANT)
                .first().extracting(UsageRecord::requestId).isEqualTo("q" + (n - 1));
        assertThat(ledger.breakdown("a", YearMonth.of(2026, 12)).get(0).requests()).isEqualTo(n);
    }
}
