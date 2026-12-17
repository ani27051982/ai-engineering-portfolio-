package dev.akdubey.ledger.events;

/**
 * A message that breaks its schema. Never retried: the consumer's error handler sends it straight to the
 * dead-letter topic.
 *
 * @author Animesh Kumar Dubey
 */
public class InvalidMessageException extends RuntimeException {

    public InvalidMessageException(String message) {
        super(message);
    }
}
