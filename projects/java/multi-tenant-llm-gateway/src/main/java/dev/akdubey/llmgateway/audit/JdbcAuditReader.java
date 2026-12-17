package dev.akdubey.llmgateway.audit;

import java.time.OffsetDateTime;
import java.util.List;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Audit trail from the {@code audit_records} table (postgres profile), across all replicas.
 *
 * @author Animesh Kumar Dubey
 */
public class JdbcAuditReader implements AuditReader {

    private final JdbcClient jdbc;

    public JdbcAuditReader(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public List<AuditEntry> recent(String tenantId, int limit) {
        String where = tenantId == null ? "" : "WHERE tenant_id = :tenant ";
        var spec = jdbc.sql("""
                SELECT request_id, occurred_at, method, path, tenant_id, model, provider, latency_ms,
                       cache_hit, status, total_tokens
                FROM audit_records
                """ + where + "ORDER BY occurred_at DESC, request_id LIMIT :limit")
                .param("limit", limit);
        if (tenantId != null) {
            spec = spec.param("tenant", tenantId);
        }
        return spec.query((rs, row) -> new AuditEntry(rs.getString("request_id"),
                        rs.getObject("occurred_at", OffsetDateTime.class).toInstant(), rs.getString("method"),
                        rs.getString("path"), rs.getString("tenant_id"), rs.getString("model"),
                        rs.getString("provider"), rs.getLong("latency_ms"), rs.getBoolean("cache_hit"),
                        rs.getInt("status"), rs.getLong("total_tokens")))
                .list();
    }
}
