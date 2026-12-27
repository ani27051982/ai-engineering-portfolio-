package dev.akdubey.llmgateway.api.error;

import dev.akdubey.llmgateway.api.RequestSizeFilter;
import dev.akdubey.llmgateway.routing.AllProvidersFailedException;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.ErrorResponse;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.servlet.resource.NoResourceFoundException;

/**
 * Controller advice that turns gateway, validation and provider failures into
 * JSON error responses.
 *
 * @author Animesh Kumar Dubey
 */
@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    private final Clock clock;

    public GlobalExceptionHandler(Clock clock) {
        this.clock = clock;
    }

    @ExceptionHandler(RateLimitedException.class)
    ResponseEntity<ApiError> rateLimited(RateLimitedException e, HttpServletRequest request) {
        return ResponseEntity.status(e.status())
                .header(HttpHeaders.RETRY_AFTER, Long.toString(e.retryAfterSeconds()))
                .body(body(e.status(), e.code(), e.getMessage(), request, null));
    }

    @ExceptionHandler(AllProvidersFailedException.class)
    ResponseEntity<ApiError> allFailed(AllProvidersFailedException e, HttpServletRequest request) {
        List<String> details = e.attempts().stream()
                .map(a -> a.provider() + ": " + a.outcome() + (a.error() != null ? " (" + a.error() + ")" : ""))
                .toList();
        return ResponseEntity.status(HttpStatus.BAD_GATEWAY)
                .body(body(HttpStatus.BAD_GATEWAY, "all_providers_failed", e.getMessage(), request, details));
    }

    @ExceptionHandler(GatewayException.class)
    ResponseEntity<ApiError> gateway(GatewayException e, HttpServletRequest request) {
        return ResponseEntity.status(e.status()).body(body(e.status(), e.code(), e.getMessage(), request, null));
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    ResponseEntity<ApiError> invalid(MethodArgumentNotValidException e, HttpServletRequest request) {
        List<String> details = e.getBindingResult().getFieldErrors().stream()
                .map(f -> f.getField() + ": " + f.getDefaultMessage())
                .toList();
        return ResponseEntity.badRequest()
                .body(body(HttpStatus.BAD_REQUEST, "validation_failed", "Request validation failed", request, details));
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    ResponseEntity<ApiError> unreadable(HttpMessageNotReadableException e, HttpServletRequest request) {
        for (Throwable t = e.getCause(); t != null; t = t.getCause()) {
            if (t instanceof RequestSizeFilter.RequestTooLargeException) {
                return ResponseEntity.status(HttpStatus.PAYLOAD_TOO_LARGE)
                        .body(body(HttpStatus.PAYLOAD_TOO_LARGE, "request_too_large", t.getMessage(), request, null));
            }
        }
        return ResponseEntity.badRequest()
                .body(body(HttpStatus.BAD_REQUEST, "malformed_json", "Request body is missing or not valid JSON", request, null));
    }

    @ExceptionHandler(NoResourceFoundException.class)
    ResponseEntity<ApiError> notFound(NoResourceFoundException e, HttpServletRequest request) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND)
                .body(body(HttpStatus.NOT_FOUND, "not_found", "No such endpoint", request, null));
    }

    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    ResponseEntity<ApiError> wrongType(MethodArgumentTypeMismatchException e, HttpServletRequest request) {
        return ResponseEntity.badRequest().body(body(HttpStatus.BAD_REQUEST, "validation_failed",
                "Request validation failed", request, List.of(e.getName() + ": has the wrong type")));
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<ApiError> unexpected(Exception e, HttpServletRequest request) {
        // Spring's own exceptions for a caller's mistake carry their status: 405, 415, 406 and so on.
        if (e instanceof ErrorResponse error && error.getStatusCode().is4xxClientError()
                && HttpStatus.resolve(error.getStatusCode().value()) instanceof HttpStatus status) {
            return ResponseEntity.status(status).headers(error.getHeaders()).contentType(MediaType.APPLICATION_JSON)
                    .body(body(status, status.name().toLowerCase(Locale.ROOT), status.getReasonPhrase(), request, null));
        }
        log.error("Unhandled error on {}", request.getRequestURI(), e);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(body(HttpStatus.INTERNAL_SERVER_ERROR, "internal_error", "Unexpected error", request, null));
    }

    private ApiError body(HttpStatus status, String code, String message, HttpServletRequest request, List<String> details) {
        return new ApiError(status.value(), code, message, request.getRequestURI(), Instant.now(clock), details);
    }
}
