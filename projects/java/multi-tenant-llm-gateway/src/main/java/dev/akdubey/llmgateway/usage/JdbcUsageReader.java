package dev.akdubey.llmgateway.usage;

import dev.akdubey.llmgateway.tenant.LocalTokenBudget;
import dev.akdubey.llmgateway.tenant.TokenBudget;
import dev.akdubey.llmgateway.tenant.UsageReader;
import dev.akdubey.llmgateway.tenant.UsageTracker;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.YearMonth;
import java.time.ZoneOffset;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Month-to-date usage summed from {@code usage_daily} (postgres profile).
 *
 * @author Animesh Kumar Dubey
 */
public class JdbcUsageReader implements UsageReader {

    private final JdbcClient jdbc;
    private final Clock clock;

    public JdbcUsageReader(JdbcClient jdbc, Clock clock) {
        this.jdbc = jdbc;
        this.clock = clock;
    }

    @Override
    public UsageTracker.Snapshot snapshot(String tenantId) {
        return month(tenantId, YearMonth.now(clock.withZone(ZoneOffset.UTC)));
    }

    public UsageTracker.Snapshot month(String tenantId, YearMonth period) {
        return jdbc.sql("""
                        SELECT coalesce(sum(requests), 0) AS requests, coalesce(sum(cache_hits), 0) AS cache_hits,
                               coalesce(sum(prompt_tokens), 0) AS prompt_tokens,
                               coalesce(sum(completion_tokens), 0) AS completion_tokens,
                               coalesce(sum(cost_usd), 0) AS cost_usd
                        FROM usage_daily
                        WHERE tenant_id = ? AND usage_date >= ? AND usage_date < ?""")
                .params(tenantId, period.atDay(1), period.plusMonths(1).atDay(1))
                .query((rs, row) -> new UsageTracker.Snapshot(period, rs.getLong("requests"), rs.getLong("cache_hits"),
                        rs.getLong("prompt_tokens"), rs.getLong("completion_tokens"),
                        rs.getBigDecimal("cost_usd").setScale(8)))
                .single();
    }

    public long tokensUsed(String tenantId, YearMonth period) {
        return month(tenantId, period).totalTokens();
    }

    /** The month's total without the requests that finished at or after {@code before}, read in one snapshot. */
    public long tokensUsedBefore(String tenantId, YearMonth period, Instant before) {
        return jdbc.sql("""
                        SELECT (SELECT coalesce(sum(prompt_tokens + completion_tokens), 0) FROM usage_daily
                                WHERE tenant_id = ? AND usage_date >= ? AND usage_date < ?)
                             - (SELECT coalesce(sum(prompt_tokens + completion_tokens), 0) FROM usage_ledger
                                WHERE tenant_id = ? AND occurred_at >= greatest(?, ?) AND occurred_at < ?)""")
                .params(tenantId, period.atDay(1), period.plusMonths(1).atDay(1),
                        tenantId, OffsetDateTime.ofInstant(before, ZoneOffset.UTC), startOf(period),
                        startOf(period.plusMonths(1)))
                .query(Long.class).single();
    }

    private static OffsetDateTime startOf(YearMonth period) {
        return period.atDay(1).atStartOfDay().atOffset(ZoneOffset.UTC);
    }

    /** Where a shared budget counter starts: the month's ledger total, or zero without Postgres. */
    public static TokenBudget.Seed seed(ObjectProvider<JdbcUsageReader> reader) {
        return (tenantId, period) -> {
            JdbcUsageReader r = reader.getIfAvailable();
            return r != null ? r.tokensUsed(tenantId, period) : 0L;
        };
    }

    /** Where a budget counter in this process starts, or zero without Postgres. */
    public static LocalTokenBudget.EarlierUsage earlierUsage(ObjectProvider<JdbcUsageReader> reader) {
        return (tenantId, period, before) -> {
            JdbcUsageReader r = reader.getIfAvailable();
            return r != null ? r.tokensUsedBefore(tenantId, period, before) : 0L;
        };
    }
}
