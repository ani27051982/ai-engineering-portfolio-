package dev.akdubey.llmgateway.api.error;

import org.springframework.http.HttpStatus;

public class UnauthorizedException extends GatewayException {
    public UnauthorizedException(String message) {
        super(HttpStatus.UNAUTHORIZED, "unauthorized", message);
    }
}
