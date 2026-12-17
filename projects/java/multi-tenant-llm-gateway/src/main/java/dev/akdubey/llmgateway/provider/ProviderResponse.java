package dev.akdubey.llmgateway.provider;

/**
 * Record for a provider reply: content plus prompt and completion token counts.
 *
 * @author Animesh Kumar Dubey
 */
public record ProviderResponse(String content, long promptTokens, long completionTokens) {
}
