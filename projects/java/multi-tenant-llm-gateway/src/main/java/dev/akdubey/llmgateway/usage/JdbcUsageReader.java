package dev.akdubey.llmgateway.usage;

import dev.akdubey.llmgateway.tenant.UsageReader;
import dev.akdubey.llmgateway.tenant.UsageTracker;
import java.time.Clock;
import java.time.YearMonth;
import java.time.ZoneOffset;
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

    /** Seed for the Redis budget counter when its key is missing. */
    public long tokensUsed(String tenantId, YearMonth period) {
        return month(tenantId, period).totalTokens();
    }

}
