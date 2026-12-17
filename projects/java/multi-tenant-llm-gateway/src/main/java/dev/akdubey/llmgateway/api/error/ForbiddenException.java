package dev.akdubey.llmgateway.api.error;

import org.springframework.http.HttpStatus;

/**
 * Gateway exception that maps to HTTP 403 with an error code and message.
 *
 * @author Animesh Kumar Dubey
 */
public class ForbiddenException extends GatewayException {
    public ForbiddenException(String code, String message) {
        super(HttpStatus.FORBIDDEN, code, message);
    }
}
