package dev.akdubey.regrag.web;

import dev.akdubey.regrag.corpus.CorpusException;
import dev.akdubey.regrag.service.AskService;
import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/**
 * One JSON error shape for every failure: {@code {"error": code, "message": text, "request_id": id}}. Messages
 * never echo the question (it may hold personal data).
 *
 * @author Animesh Kumar Dubey
 */
@RestControllerAdvice
public class ApiExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    @ExceptionHandler(ApiException.class)
    ResponseEntity<Map<String, Object>> api(ApiException e) {
        return body(e.status(), e.code(), e.getMessage());
    }

    @ExceptionHandler(AskService.RateLimitedException.class)
    ResponseEntity<Map<String, Object>> rateLimited(AskService.RateLimitedException e) {
        return body(HttpStatus.TOO_MANY_REQUESTS, "rate_limited", e.getMessage());
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    ResponseEntity<Map<String, Object>> invalid(MethodArgumentNotValidException e) {
        String message = e.getBindingResult().getFieldErrors().stream()
                .map(f -> f.getField() + " " + f.getDefaultMessage()).sorted().findFirst().orElse("invalid request");
        return body(HttpStatus.BAD_REQUEST, "invalid_request", message);
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    ResponseEntity<Map<String, Object>> unreadable(HttpMessageNotReadableException e) {
        return body(HttpStatus.BAD_REQUEST, "invalid_request", "request body is not valid JSON for this endpoint");
    }

    @ExceptionHandler({IllegalArgumentException.class, CorpusException.class})
    ResponseEntity<Map<String, Object>> badArgument(RuntimeException e) {
        return body(HttpStatus.BAD_REQUEST, "invalid_request", e.getMessage());
    }

    @ExceptionHandler(IllegalStateException.class)
    ResponseEntity<Map<String, Object>> notReady(IllegalStateException e) {
        log.warn("request failed: {}", e.getMessage());
        return body(HttpStatus.SERVICE_UNAVAILABLE, "not_ready", e.getMessage());
    }

    private static ResponseEntity<Map<String, Object>> body(HttpStatus status, String code, String message) {
        Map<String, Object> b = new LinkedHashMap<>();
        b.put("error", code);
        b.put("message", message);
        b.put("request_id", MDC.get(RequestIdFilter.MDC_KEY));
        return ResponseEntity.status(status).body(b);
    }
}
