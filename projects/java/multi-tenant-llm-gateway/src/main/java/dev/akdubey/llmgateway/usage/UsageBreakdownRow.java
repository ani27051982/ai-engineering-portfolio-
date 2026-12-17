package dev.akdubey.llmgateway.usage;

import java.math.BigDecimal;

/**
 * Month-to-date usage of one tenant for one logical model served by one provider model, as listed by
 * {@code GET /v1/usage/breakdown}.
 *
 * @author Animesh Kumar Dubey
 */
public record UsageBreakdownRow(
        String model,
        String provider,
        String providerModel,
        long requests,
        long cacheHits,
        long promptTokens,
        long completionTokens,
        long totalTokens,
        BigDecimal costUsd) {
}
