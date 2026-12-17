package dev.akdubey.regrag.answer;

/**
 * A chat model behind plain HTTP: one system prompt, one user message, the reply text. Adapters:
 * {@link OpenAiChat} and {@link AnthropicChat}. Tests use fakes or a mocked transport; nothing in this project
 * calls a real model unless an API key is set.
 *
 * @author Animesh Kumar Dubey
 */
public interface ChatModel {

    String name();

    /** @throws LlmException when the provider cannot be reached or answers with an error */
    String complete(String system, String user);

    /** The provider failed; the message never contains the prompt or the API key. */
    class LlmException extends RuntimeException {
        public LlmException(String message) {
            super(message);
        }
    }
}
