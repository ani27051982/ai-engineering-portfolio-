package dev.akdubey.llmgateway.usage;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Writes one usage event to Postgres in a single transaction: the audit record, and for
 * billable events the ledger row and the increment of the tenant's daily totals.
 *
 * <p>Idempotent by request id: the audit insert is {@code ON CONFLICT (request_id) DO NOTHING},
 * and when it inserts nothing the event was already recorded, so the ledger and the totals are
 * left alone. A redelivered Kafka record therefore changes nothing.
 *
 * @author Animesh Kumar Dubey
 */
public class UsageRecorder {

    public enum Outcome { RECORDED, AUDIT_ONLY, DUPLICATE }

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;

    public UsageRecorder(JdbcClient jdbc, TransactionTemplate tx) {
        this.jdbc = jdbc;
        this.tx = tx;
    }

    public Outcome record(UsageEvent e) {
        OffsetDateTime at = OffsetDateTime.ofInstant(e.occurredAt(), ZoneOffset.UTC);
        return tx.execute(status -> {
            int inserted = jdbc.sql("""
                            INSERT INTO audit_records (request_id, occurred_at, tenant_id, method, path, status,
                                latency_ms, model, provider, provider_model, cache_hit, total_tokens)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            ON CONFLICT (request_id) DO NOTHING""")
                    .params(e.requestId(), at, e.tenantId(), e.method(), e.path(), e.status(), e.latencyMs(),
                            e.model(), e.provider(), e.providerModel(), e.cacheHit(), e.totalTokens())
                    .update();
            if (inserted == 0) {
                return Outcome.DUPLICATE;
            }
            if (!e.billable() || UsageEvent.UNAUTHENTICATED.equals(e.tenantId())) {
                return Outcome.AUDIT_ONLY;
            }
            jdbc.sql("""
                            INSERT INTO usage_ledger (request_id, tenant_id, occurred_at, model, provider,
                                provider_model, cache_hit, prompt_tokens, completion_tokens, cost_usd)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""")
                    .params(e.requestId(), e.tenantId(), at, e.model(), e.provider(), e.providerModel(),
                            e.cacheHit(), e.promptTokens(), e.completionTokens(), e.costUsd())
                    .update();
            jdbc.sql("""
                            INSERT INTO usage_daily AS d (tenant_id, usage_date, requests, cache_hits,
                                prompt_tokens, completion_tokens, cost_usd)
                            VALUES (?, ?, 1, ?, ?, ?, ?)
                            ON CONFLICT (tenant_id, usage_date) DO UPDATE SET
                                requests = d.requests + 1,
                                cache_hits = d.cache_hits + EXCLUDED.cache_hits,
                                prompt_tokens = d.prompt_tokens + EXCLUDED.prompt_tokens,
                                completion_tokens = d.completion_tokens + EXCLUDED.completion_tokens,
                                cost_usd = d.cost_usd + EXCLUDED.cost_usd,
                                updated_at = now()""")
                    .params(e.tenantId(), at.toLocalDate(), e.cacheHit() ? 1 : 0, e.promptTokens(),
                            e.completionTokens(), e.costUsd())
                    .update();
            return Outcome.RECORDED;
        });
    }
}
