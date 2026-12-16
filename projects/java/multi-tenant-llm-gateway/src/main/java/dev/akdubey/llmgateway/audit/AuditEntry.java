package dev.akdubey.llmgateway.audit;

import java.time.Instant;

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
