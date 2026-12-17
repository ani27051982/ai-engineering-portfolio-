package dev.akdubey.llmgateway.usage.kafka;

/**
 * A record that can never be processed (not JSON, unknown schema version, fails the schema, key
 * does not match the tenant). Not retried: it goes straight to the dead-letter topic.
 *
 * @author Animesh Kumar Dubey
 */
public class PoisonMessageException extends RuntimeException {

    public PoisonMessageException(String message) {
        super(message);
    }

    public PoisonMessageException(String message, Throwable cause) {
        super(message, cause);
    }
}
