package dev.akdubey.regrag.events;

/**
 * A record that can never be processed (not JSON, or not valid against the schema). Not retried: it goes straight
 * to the dead-letter topic.
 *
 * @author Animesh Kumar Dubey
 */
public class PoisonMessageException extends RuntimeException {

    public PoisonMessageException(String message) {
        super(message);
    }
}
