package dev.akdubey.llmgateway.api.error;

import org.springframework.http.HttpStatus;

/** Base type for errors that map directly to an HTTP status and a stable error code.
 *
 * @author Animesh Kumar Dubey
 */
public class GatewayException extends RuntimeException {

    private final HttpStatus status;
    private final String code;

    public GatewayException(HttpStatus status, String code, String message) {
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
