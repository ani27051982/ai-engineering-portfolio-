package dev.akdubey.llmgateway.api.dto;

import java.math.BigDecimal;

/**
 * Response record for a tenant's monthly usage, cost and remaining token
 * budget.
 *
 * @author Animesh Kumar Dubey
 */
public record UsageResponse(
        String tenantId,
        String period,
        long requests,
        long cacheHits,
        long promptTokens,
        long completionTokens,
        long totalTokens,
        BigDecimal costUsd,
        long monthlyTokenBudget,
        long remainingTokens,
        int requestsPerMinute) {
}
