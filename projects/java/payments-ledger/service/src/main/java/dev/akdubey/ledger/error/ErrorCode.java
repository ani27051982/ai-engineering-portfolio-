package dev.akdubey.ledger.error;

import org.springframework.http.HttpStatus;

/**
 * Every error the API can return, with its HTTP status and the machine readable {@code code} that goes into the
 * RFC 7807 problem body. The Python implementation of this service uses the same codes and statuses.
 *
 * @author Animesh Kumar Dubey
 */
public enum ErrorCode {
    VALIDATION_FAILED(HttpStatus.BAD_REQUEST, "validation_error", "Request validation failed"),
    MALFORMED_REQUEST(HttpStatus.BAD_REQUEST, "validation_error", "Malformed request body"),
    IDEMPOTENCY_KEY_MISSING(HttpStatus.BAD_REQUEST, "missing_idempotency_key", "Idempotency-Key header is required"),
    IDEMPOTENCY_KEY_INVALID(HttpStatus.BAD_REQUEST, "validation_error", "Idempotency-Key header is invalid"),
    INVALID_SETTLEMENT_FILE(HttpStatus.BAD_REQUEST, "invalid_settlement_file", "Settlement file is invalid"),
    PAYLOAD_TOO_LARGE(HttpStatus.PAYLOAD_TOO_LARGE, "payload_too_large", "Request body is too large"),
    UNAUTHENTICATED(HttpStatus.UNAUTHORIZED, "unauthenticated", "Sign-in is required"),
    FORBIDDEN(HttpStatus.FORBIDDEN, "forbidden", "The role does not allow this"),
    SIGN_IN_UNAVAILABLE(HttpStatus.SERVICE_UNAVAILABLE, "sign_in_unavailable", "Sign-in is unavailable"),
    NOT_FOUND(HttpStatus.NOT_FOUND, "not_found", "Resource not found"),
    // An unknown merchant on POST /v1/payments is a 404 for the merchant, as in the Python implementation.
    UNKNOWN_MERCHANT(HttpStatus.NOT_FOUND, "not_found", "Unknown merchant"),
    ACCOUNT_EXISTS(HttpStatus.CONFLICT, "already_exists", "Account already exists"),
    MERCHANT_EXISTS(HttpStatus.CONFLICT, "already_exists", "Merchant already exists"),
    ILLEGAL_STATE_TRANSITION(HttpStatus.CONFLICT, "illegal_transition", "Illegal payment state transition"),
    REQUEST_IN_PROGRESS(HttpStatus.CONFLICT, "request_in_progress",
            "A request with this Idempotency-Key is in progress"),
    IDEMPOTENCY_KEY_REUSED(HttpStatus.UNPROCESSABLE_ENTITY, "idempotency_key_reused",
            "Idempotency-Key reused with a different request"),
    AMOUNT_EXCEEDS_AUTHORIZED(HttpStatus.UNPROCESSABLE_ENTITY, "invalid_amount",
            "Capture amount exceeds the authorized amount"),
    REFUND_EXCEEDS_CAPTURED(HttpStatus.UNPROCESSABLE_ENTITY, "invalid_amount",
            "Refund amount exceeds the refundable amount"),
    LEDGER_INVARIANT_VIOLATED(HttpStatus.INTERNAL_SERVER_ERROR, "ledger_invariant_violation",
            "Ledger invariant violated"),
    SERVICE_UNAVAILABLE(HttpStatus.SERVICE_UNAVAILABLE, "service_unavailable", "A backing service is unavailable"),
    INTERNAL_ERROR(HttpStatus.INTERNAL_SERVER_ERROR, "internal_error", "Internal error");

    private final HttpStatus status;
    private final String code;
    private final String title;

    ErrorCode(HttpStatus status, String code, String title) {
        this.status = status;
        this.code = code;
        this.title = title;
    }

    public HttpStatus status() {
        return status;
    }

    public String title() {
        return title;
    }

    /**
     * The snake_case code clients match on, for example {@code idempotency_key_reused}. Several constants share a
     * code (every 400 for bad input is {@code validation_error}), because clients match on the code while the
     * constant keeps the log line precise.
     */
    public String code() {
        return code;
    }

    /** Problem type URI; a URN, so no client tries to fetch it. */
    public String type() {
        return "urn:payments-ledger:problem:" + code();
    }
}
