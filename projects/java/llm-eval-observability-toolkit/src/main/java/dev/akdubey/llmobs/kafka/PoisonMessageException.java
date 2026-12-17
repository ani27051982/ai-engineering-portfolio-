package dev.akdubey.llmobs.kafka;

/**
 * A record that can never be processed (not JSON, wrong schema version, schema violation, key mismatch). It goes
 * straight to the dead-letter topic without retries.
 *
 * @author Animesh Kumar Dubey
 */
public class PoisonMessageException extends RuntimeException {

    public PoisonMessageException(String message) {
        super(message);
    }
}
