package dev.akdubey.llmgateway.audit;

import java.time.Instant;

/**
 * Record for one audited request: tenant, model, provider, latency, cache hit,
 * status and tokens.
 *
 * @author Animesh Kumar Dubey
 */
public record AuditEntry(
        String requestId,
        Instant timestamp,
        String method,
        String path,
        String tenantId,
        String model,
        String provider,
        long latencyMs,
        boolean cacheHit,
        int status,
        long tokenEstimate) {
}
