package dev.akdubey.llmgateway.api.error;

import org.springframework.http.HttpStatus;

/**
 * Gateway exception that maps to HTTP 429 and carries the retry-after seconds.
 *
 * @author Animesh Kumar Dubey
 */
public class RateLimitedException extends GatewayException {

    private final long retryAfterSeconds;

    public RateLimitedException(String code, String message, long retryAfterSeconds) {
        super(HttpStatus.TOO_MANY_REQUESTS, code, message);
        this.retryAfterSeconds = retryAfterSeconds;
    }

    public long retryAfterSeconds() {
        return retryAfterSeconds;
    }
}
