package dev.frauddecisioning.messaging;

/**
 * A message that can never be processed (not JSON, fails its JSON Schema, unknown schema version). Consumers do
 * not retry it: the error handler sends it straight to the dead-letter topic.
 *
 * @author Animesh Kumar Dubey
 */
public class InvalidMessageException extends RuntimeException {

    public InvalidMessageException(String message) {
        super(message);
    }

    public InvalidMessageException(String message, Throwable cause) {
        super(message, cause);
    }
}
