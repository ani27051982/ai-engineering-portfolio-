package dev.akdubey.llmobs.sdk.llm;

import java.util.List;
import java.util.Map;

/**
 * One model call: model id, optional system prompt, the user prompt, the retrieved documents, output limits and
 * hints. The caller puts the documents into the prompt text (that is what the model reads); {@code context}
 * carries them separately so the span can record them as {@code llmobs.retrieval.documents} for the
 * groundedness evaluator. A null context means no retrieval happened; an empty one means retrieval found nothing.
 *
 * <p>{@code hints} are for the offline stand-in only and are never sent to a real provider (see
 * {@link StandInModel} for the keys).
 *
 * @author Animesh Kumar Dubey
 */
public record LlmRequest(String model, String system, String prompt, List<String> context, int maxTokens,
                         double temperature, Map<String, String> hints) {

    public LlmRequest {
        context = context == null ? null : List.copyOf(context);
        hints = hints == null ? Map.of() : Map.copyOf(hints);
    }

    public static LlmRequest of(String model, String system, String prompt) {
        return new LlmRequest(model, system, prompt, null, 512, 0.0, Map.of());
    }

    /** The user message a provider is sent. */
    public String userContent() {
        return prompt;
    }
}
