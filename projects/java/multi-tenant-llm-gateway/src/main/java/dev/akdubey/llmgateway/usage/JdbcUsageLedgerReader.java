package dev.akdubey.llmgateway.usage;

import java.time.OffsetDateTime;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.util.List;
import org.springframework.jdbc.core.simple.JdbcClient;

/** The usage ledger from the {@code usage_ledger} table (postgres profile), across all replicas.
 *
 * @author Animesh Kumar Dubey
 */
public class JdbcUsageLedgerReader implements UsageLedgerReader {

    private final JdbcClient jdbc;

    public JdbcUsageLedgerReader(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public List<UsageRecord> recent(String tenantId, int limit) {
        return jdbc.sql("""
                        SELECT request_id, occurred_at, model, provider, provider_model, cache_hit,
                               prompt_tokens, completion_tokens, cost_usd
                        FROM usage_ledger
                        WHERE tenant_id = ?
                        ORDER BY occurred_at DESC, request_id
                        LIMIT ?""")
                .params(tenantId, limit)
                .query((rs, row) -> new UsageRecord(rs.getString("request_id"),
                        rs.getObject("occurred_at", OffsetDateTime.class).toInstant(), rs.getString("model"),
                        rs.getString("provider"), rs.getString("provider_model"), rs.getBoolean("cache_hit"),
                        rs.getLong("prompt_tokens"), rs.getLong("completion_tokens"),
                        rs.getLong("prompt_tokens") + rs.getLong("completion_tokens"), rs.getBigDecimal("cost_usd")))
                .list();
    }

    @Override
    public List<UsageBreakdownRow> breakdown(String tenantId, YearMonth period) {
        return jdbc.sql("""
                        SELECT model, provider, provider_model, count(*) AS requests,
                               count(*) FILTER (WHERE cache_hit) AS cache_hits,
                               coalesce(sum(prompt_tokens), 0) AS prompt_tokens,
                               coalesce(sum(completion_tokens), 0) AS completion_tokens,
                               coalesce(sum(cost_usd), 0) AS cost_usd
                        FROM usage_ledger
                        WHERE tenant_id = ? AND occurred_at >= ? AND occurred_at < ?
                        GROUP BY model, provider, provider_model
                        ORDER BY cost_usd DESC, requests DESC, model, provider_model""")
                .params(tenantId, period.atDay(1).atStartOfDay().atOffset(ZoneOffset.UTC),
                        period.plusMonths(1).atDay(1).atStartOfDay().atOffset(ZoneOffset.UTC))
                .query((rs, row) -> new UsageBreakdownRow(rs.getString("model"), rs.getString("provider"),
                        rs.getString("provider_model"), rs.getLong("requests"), rs.getLong("cache_hits"),
                        rs.getLong("prompt_tokens"), rs.getLong("completion_tokens"),
                        rs.getLong("prompt_tokens") + rs.getLong("completion_tokens"),
                        rs.getBigDecimal("cost_usd").setScale(8)))
                .list();
    }
}
