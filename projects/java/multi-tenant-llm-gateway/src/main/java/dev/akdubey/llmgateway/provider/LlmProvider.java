package dev.akdubey.llmgateway.provider;

/** A backend that can complete a chat prompt. Implementations must be thread safe. */
public interface LlmProvider {

    /** Name used in routing configuration, e.g. "openai". */
    String name();

    /** False when the provider is not configured (for example no API key); the router skips it. */
    default boolean isAvailable() {
        return true;
    }

    ProviderResponse complete(ProviderRequest request);
}
