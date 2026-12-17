package dev.akdubey.llmgateway.usage;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * One billable request of a tenant: a row of the usage ledger, as listed by {@code GET /v1/usage/records}.
 * Cache hits are included with zero tokens and zero cost.
 *
 * @author Animesh Kumar Dubey
 */
public record UsageRecord(
        String requestId,
        Instant occurredAt,
        String model,
        String provider,
        String providerModel,
        boolean cacheHit,
        long promptTokens,
        long completionTokens,
        long totalTokens,
        BigDecimal costUsd) {

    static UsageRecord of(UsageEvent e) {
        return new UsageRecord(e.requestId(), e.occurredAt(), e.model(), e.provider(), e.providerModel(),
                e.cacheHit(), e.promptTokens(), e.completionTokens(), e.totalTokens(), e.costUsd());
    }
}
