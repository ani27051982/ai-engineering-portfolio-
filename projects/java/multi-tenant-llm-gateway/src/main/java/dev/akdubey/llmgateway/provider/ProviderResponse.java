package dev.akdubey.llmgateway.provider;

public record ProviderResponse(String content, long promptTokens, long completionTokens) {
}
