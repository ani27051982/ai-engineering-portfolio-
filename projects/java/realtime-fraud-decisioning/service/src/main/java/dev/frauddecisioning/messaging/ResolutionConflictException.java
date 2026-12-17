package dev.frauddecisioning.messaging;

/** A resolution message disagrees with the outcome already recorded for the case. Not retried; dead-lettered.
 *
 * @author Animesh Kumar Dubey
 */
public class ResolutionConflictException extends RuntimeException {

    public ResolutionConflictException(String message) {
        super(message);
    }
}
