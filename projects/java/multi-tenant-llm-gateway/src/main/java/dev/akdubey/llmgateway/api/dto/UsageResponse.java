package dev.akdubey.llmgateway.api.dto;

import java.math.BigDecimal;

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
