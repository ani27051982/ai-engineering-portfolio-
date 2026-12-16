package dev.akdubey.llmgateway.api.dto;

public record UsageResponse(
        String tenantId,
        String period,
        long requests,
        long cacheHits,
        long promptTokens,
        long completionTokens,
        long totalTokens,
        long monthlyTokenBudget,
        long remainingTokens,
        int requestsPerMinute) {
}
