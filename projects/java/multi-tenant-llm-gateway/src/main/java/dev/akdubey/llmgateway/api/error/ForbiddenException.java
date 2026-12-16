package dev.akdubey.llmgateway.api.error;

import org.springframework.http.HttpStatus;

public class ForbiddenException extends GatewayException {
    public ForbiddenException(String code, String message) {
        super(HttpStatus.FORBIDDEN, code, message);
    }
}
