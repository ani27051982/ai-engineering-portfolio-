package dev.akdubey.llmgateway.provider;

/**
 * Runtime exception thrown when an LLM provider call fails.
 *
 * @author Animesh Kumar Dubey
 */
public class ProviderException extends RuntimeException {
    public ProviderException(String message) {
        super(message);
    }

    public ProviderException(String message, Throwable cause) {
        super(message, cause);
    }
}
