package dev.akdubey.llmgateway.api.error;

import org.springframework.http.HttpStatus;

/**
 * Gateway exception that maps to HTTP 401 with the unauthorized error code.
 *
 * @author Animesh Kumar Dubey
 */
public class UnauthorizedException extends GatewayException {
    public UnauthorizedException(String message) {
        super(HttpStatus.UNAUTHORIZED, "unauthorized", message);
    }
}
