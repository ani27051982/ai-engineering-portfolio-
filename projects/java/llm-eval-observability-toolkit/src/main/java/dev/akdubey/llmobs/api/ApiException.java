package dev.akdubey.llmobs.api;

/**
 * An error answer with an HTTP status and a message; {@code retryAfterSeconds} is sent as Retry-After when set.
 *
 * @author Animesh Kumar Dubey
 */
public class ApiException extends RuntimeException {

    private final int status;
    private final Long retryAfterSeconds;

    public ApiException(int status, String message) {
        this(status, message, null);
    }

    public ApiException(int status, String message, Long retryAfterSeconds) {
        super(message);
        this.status = status;
        this.retryAfterSeconds = retryAfterSeconds;
    }

    public int status() {
        return status;
    }

    public Long retryAfterSeconds() {
        return retryAfterSeconds;
    }
}
