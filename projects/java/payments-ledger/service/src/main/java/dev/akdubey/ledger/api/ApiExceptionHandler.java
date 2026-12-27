package dev.akdubey.ledger.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.LedgerException;
import dev.akdubey.ledger.error.Problems;
import dev.akdubey.ledger.idempotency.IdempotencyService;
import dev.akdubey.ledger.idempotency.StoredResponse;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.web.HttpMediaTypeNotAcceptableException;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.multipart.MaxUploadSizeExceededException;
import org.springframework.web.multipart.MultipartException;
import org.springframework.web.servlet.resource.NoResourceFoundException;

/**
 * Turns every error into an RFC 7807 problem ({@code application/problem+json}) with a stable {@code code}.
 * A 409 {@code request_in_progress} also carries {@code Retry-After}.
 *
 * @author Animesh Kumar Dubey
 */
@RestControllerAdvice
public class ApiExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    private final Problems problems;

    public ApiExceptionHandler(ObjectMapper mapper) {
        this.problems = new Problems(mapper);
    }

    @ExceptionHandler(LedgerException.class)
    ResponseEntity<String> ledger(LedgerException e, HttpServletRequest request) {
        if (e.code().status().is5xxServerError()) {
            log.error("{} on {} {}: {}", e.code().code(), request.getMethod(), request.getRequestURI(),
                    e.getMessage());
        } else {
            log.info("{} on {} {}: {}", e.code().code(), request.getMethod(), request.getRequestURI(),
                    e.getMessage());
        }
        ResponseEntity<String> response = respond(problems.render(e, request.getRequestURI()));
        if (e.code() == ErrorCode.REQUEST_IN_PROGRESS) {
            return ResponseEntity.status(response.getStatusCode()).headers(response.getHeaders())
                    .header(HttpHeaders.RETRY_AFTER, Integer.toString(IdempotencyService.RETRY_AFTER_SECONDS))
                    .body(response.getBody());
        }
        return response;
    }

    @ExceptionHandler({MethodArgumentTypeMismatchException.class, MissingServletRequestParameterException.class,
            MultipartException.class})
    ResponseEntity<String> badParameter(Exception e, HttpServletRequest request) {
        return problem(ErrorCode.VALIDATION_FAILED, e.getMessage(), request);
    }

    /** A multipart upload over spring.servlet.multipart's limits. */
    @ExceptionHandler(MaxUploadSizeExceededException.class)
    ResponseEntity<String> tooLarge(MaxUploadSizeExceededException e, HttpServletRequest request) {
        return problem(ErrorCode.PAYLOAD_TOO_LARGE, BodyLimitFilter.detail(BodyLimitFilter.MAX_FILE_BYTES), request);
    }

    /** The body ended early, or grew over the limit while it was read. */
    @ExceptionHandler(HttpMessageNotReadableException.class)
    ResponseEntity<String> unreadable(HttpMessageNotReadableException e, HttpServletRequest request) {
        return e.getCause() instanceof BodyLimitFilter.BodyTooLargeException tooLarge
                ? problem(ErrorCode.PAYLOAD_TOO_LARGE, tooLarge.getMessage(), request)
                : problem(ErrorCode.MALFORMED_REQUEST, "the request body could not be read", request);
    }

    @ExceptionHandler(HttpMediaTypeNotAcceptableException.class)
    ResponseEntity<String> accept(HttpMediaTypeNotAcceptableException e, HttpServletRequest request) {
        return problem(ErrorCode.MALFORMED_REQUEST, "this API answers with application/json; the Accept header does"
                + " not allow it", request);
    }

    @ExceptionHandler(HttpMediaTypeNotSupportedException.class)
    ResponseEntity<String> mediaType(HttpMediaTypeNotSupportedException e, HttpServletRequest request) {
        return problem(ErrorCode.MALFORMED_REQUEST, "unsupported content type " + e.getContentType(), request);
    }

    @ExceptionHandler(HttpRequestMethodNotSupportedException.class)
    ResponseEntity<String> method(HttpRequestMethodNotSupportedException e, HttpServletRequest request) {
        return problem(ErrorCode.NOT_FOUND, "no " + e.getMethod() + " route for " + request.getRequestURI(), request);
    }

    @ExceptionHandler(NoResourceFoundException.class)
    ResponseEntity<String> notFound(NoResourceFoundException e, HttpServletRequest request) {
        return problem(ErrorCode.NOT_FOUND, "no route " + request.getRequestURI(), request);
    }

    /** Without a connection a transaction cannot start either; that is a TransactionException, not a DAO one. */
    @ExceptionHandler({CannotGetJdbcConnectionException.class, DataAccessResourceFailureException.class,
            CannotCreateTransactionException.class})
    ResponseEntity<String> unavailable(Exception e, HttpServletRequest request) {
        log.error("Backing service unavailable on {} {}: {}", request.getMethod(), request.getRequestURI(),
                e.toString());
        return problem(ErrorCode.SERVICE_UNAVAILABLE, "the database is unavailable; retry with the same"
                + " Idempotency-Key", request);
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<String> unexpected(Exception e, HttpServletRequest request) {
        log.error("Unexpected error on {} {}", request.getMethod(), request.getRequestURI(), e);
        return problem(ErrorCode.INTERNAL_ERROR, "internal error; retry with the same Idempotency-Key", request);
    }

    private ResponseEntity<String> problem(ErrorCode code, String detail, HttpServletRequest request) {
        return respond(problems.render(code, detail, request.getRequestURI(), Map.of()));
    }

    static ResponseEntity<String> respond(StoredResponse r) {
        return ResponseEntity.status(r.status())
                .contentType(r.isProblem() ? MediaType.APPLICATION_PROBLEM_JSON : MediaType.APPLICATION_JSON)
                .body(r.body());
    }
}
