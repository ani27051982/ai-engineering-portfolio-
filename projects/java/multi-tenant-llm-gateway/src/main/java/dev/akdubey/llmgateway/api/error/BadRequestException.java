package dev.akdubey.llmgateway.api.error;

import org.springframework.http.HttpStatus;

/**
 * Gateway exception that maps to HTTP 400 with an error code and message.
 *
 * @author Animesh Kumar Dubey
 */
public class BadRequestException extends GatewayException {
    public BadRequestException(String code, String message) {
        super(HttpStatus.BAD_REQUEST, code, message);
    }
}
