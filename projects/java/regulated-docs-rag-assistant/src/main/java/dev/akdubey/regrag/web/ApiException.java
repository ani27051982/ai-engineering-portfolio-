package dev.akdubey.regrag.web;

import org.springframework.http.HttpStatus;

/**
 * An error with its HTTP status and a stable error code for the JSON body.
 *
 * @author Animesh Kumar Dubey
 */
public class ApiException extends RuntimeException {

    private final HttpStatus status;
    private final String code;

    public ApiException(HttpStatus status, String code, String message) {
        super(message);
        this.status = status;
        this.code = code;
    }

    public HttpStatus status() {
        return status;
    }

    public String code() {
        return code;
    }
}
