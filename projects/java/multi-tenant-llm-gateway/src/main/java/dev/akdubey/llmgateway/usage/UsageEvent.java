package dev.akdubey.llmgateway.usage;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.math.BigDecimal;
import java.time.Instant;

/**
 * One record per API request: the audit fields plus token usage and cost. This is the value
 * published to the {@code gateway.usage} topic (schema: {@code schemas/gateway.usage.v1.json}).
 *
 * @param requestId  unique per request; the dedupe key of the billing consumer
 * @param tenantId   the authenticated tenant, {@code admin} for the admin API, or {@code unauthenticated}
 * @param billable   true when the request reached usage accounting (a served chat, cache hits
 *                   included); only billable events go into the usage ledger and daily totals
 *
 * @author Animesh Kumar Dubey
 */
@JsonInclude(JsonInclude.Include.ALWAYS)
public record UsageEvent(
        int schemaVersion,
        String requestId,
        Instant occurredAt,
        String tenantId,
        String method,
        String path,
        int status,
        long latencyMs,
        String model,
        String provider,
        String providerModel,
        boolean cacheHit,
        boolean billable,
        long promptTokens,
        long completionTokens,
        long totalTokens,
        BigDecimal costUsd) {

    public static final int SCHEMA_VERSION = 1;
    public static final String UNAUTHENTICATED = "unauthenticated";
    public static final String ADMIN = "admin";
}
