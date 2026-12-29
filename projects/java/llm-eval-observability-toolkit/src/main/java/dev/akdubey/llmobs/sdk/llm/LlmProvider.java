package dev.akdubey.llmobs.sdk.llm;

/**
 * A chat model behind one method. Implementations: {@link StandInModel} (offline, deterministic, labelled as a
 * stand-in), {@link OpenAiProvider} and {@link AnthropicProvider} (plain HTTP, switched on by API keys).
 *
 * @author Animesh Kumar Dubey
 */
public interface LlmProvider {

    /** The {@code gen_ai.system} value, for example {@code openai}, {@code anthropic} or {@code standin}. */
    String system();

    LlmResponse complete(LlmRequest request);

    /** False when the provider's models refuse sampling parameters, so the span does not claim one was sent. */
    default boolean sendsTemperature() {
        return true;
    }
}
