package dev.akdubey.llmgateway.api.error;

import org.springframework.http.HttpStatus;

public class BadRequestException extends GatewayException {
    public BadRequestException(String code, String message) {
        super(HttpStatus.BAD_REQUEST, code, message);
    }
}
