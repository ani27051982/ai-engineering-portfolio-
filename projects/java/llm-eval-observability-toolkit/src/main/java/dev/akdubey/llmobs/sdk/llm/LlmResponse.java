package dev.akdubey.llmobs.sdk.llm;

import java.util.List;

/**
 * A model answer with the usage the provider reported.
 *
 * @author Animesh Kumar Dubey
 */
public record LlmResponse(String model, String text, int inputTokens, int outputTokens, List<String> finishReasons) {

    public LlmResponse {
        finishReasons = finishReasons == null ? List.of() : List.copyOf(finishReasons);
    }
}
