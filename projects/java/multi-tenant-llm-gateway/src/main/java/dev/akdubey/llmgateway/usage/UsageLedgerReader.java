package dev.akdubey.llmgateway.usage;

import java.time.YearMonth;
import java.util.List;

/**
 * Read side of the per-request usage ledger, for the tenant's own billing views. In memory by default
 * ({@link InMemoryUsageLedger}); with Postgres it reads the {@code usage_ledger} table ({@link JdbcUsageLedgerReader}),
 * which the usage pipeline fills asynchronously.
 *
 * @author Animesh Kumar Dubey
 */
public interface UsageLedgerReader {

    /** The tenant's most recent billable requests, newest first. */
    List<UsageRecord> recent(String tenantId, int limit);

    /** The tenant's usage in {@code period} (UTC), grouped by model, provider and provider model, highest cost first. */
    List<UsageBreakdownRow> breakdown(String tenantId, YearMonth period);
}
