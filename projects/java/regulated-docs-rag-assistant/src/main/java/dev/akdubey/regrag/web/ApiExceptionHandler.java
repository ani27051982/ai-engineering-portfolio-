package dev.akdubey.regrag.web;

import dev.akdubey.regrag.corpus.CorpusException;
import dev.akdubey.regrag.pipeline.RagEngine;
import dev.akdubey.regrag.retrieval.HttpEmbedder;
import dev.akdubey.regrag.service.AskService;
import dev.akdubey.regrag.store.StoreOutage;
import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

/**
 * One JSON error shape for every failure: {@code {"error": code, "message": text, "request_id": id}}. Messages
 * never repeat the input (it may hold personal data).
 *
 * @author Animesh Kumar Dubey
 */
@RestControllerAdvice
public class ApiExceptionHandler extends ResponseEntityExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    @ExceptionHandler(ApiException.class)
    ResponseEntity<Object> api(ApiException e) {
        return body(e.status(), e.code(), e.getMessage());
    }

    @ExceptionHandler(AskService.RateLimitedException.class)
    ResponseEntity<Object> rateLimited(AskService.RateLimitedException e) {
        return body(HttpStatus.TOO_MANY_REQUESTS, "rate_limited", e.getMessage());
    }

    @ExceptionHandler(BodyLimitFilter.BodyTooLargeException.class)
    ResponseEntity<Object> tooLarge(BodyLimitFilter.BodyTooLargeException e) {
        return body(HttpStatus.PAYLOAD_TOO_LARGE, "payload_too_large", e.getMessage());
    }

    @ExceptionHandler(CorpusException.class)
    ResponseEntity<Object> badDocument(CorpusException e) {
        return body(HttpStatus.BAD_REQUEST, "invalid_request", e.getMessage());
    }

    @ExceptionHandler(RagEngine.NotReadyException.class)
    ResponseEntity<Object> notReady(RagEngine.NotReadyException e) {
        return body(HttpStatus.SERVICE_UNAVAILABLE, "not_ready", e.getMessage());
    }

    @ExceptionHandler(HttpEmbedder.EmbeddingException.class)
    ResponseEntity<Object> embedding(HttpEmbedder.EmbeddingException e) {
        log.warn("embedding service failed: {}", e.getMessage());
        return body(HttpStatus.SERVICE_UNAVAILABLE, "embedding_unavailable",
                "the embedding service could not be used, try again in a minute");
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<Object> unexpected(Exception e) {
        if (StoreOutage.is(e)) {
            log.warn("database not available: {}", e.getMessage());
            return body(HttpStatus.SERVICE_UNAVAILABLE, "store_unavailable",
                    "the database cannot be reached, try again in a minute");
        }
        log.error("unexpected error", e);
        return body(HttpStatus.INTERNAL_SERVER_ERROR, "internal_error", "unexpected error");
    }

    /** Framework errors: not found, wrong method or media type, an unreadable body or parameter. */
    @Override
    protected ResponseEntity<Object> handleExceptionInternal(Exception e, Object problem, HttpHeaders headers,
            HttpStatusCode status, WebRequest request) {
        for (Throwable t = e.getCause(); t != null; t = t.getCause()) {
            if (t instanceof BodyLimitFilter.BodyTooLargeException tooLarge) {
                return tooLarge(tooLarge); // the JSON reader wraps it
            }
        }
        String message = switch (e) {
            case MethodArgumentNotValidException invalid -> invalid.getBindingResult().getFieldErrors().stream()
                    .map(f -> f.getField() + " " + f.getDefaultMessage()).sorted().findFirst()
                    .orElse("invalid request");
            case HttpMessageNotReadableException unreadable ->
                    "request body is not valid JSON for this endpoint, or has an unknown field";
            default -> {
                HttpStatus known = HttpStatus.resolve(status.value());
                yield known == null ? "invalid request" : known.getReasonPhrase();
            }
        };
        String code = switch (status.value()) {
            case 404 -> "not_found";
            case 405 -> "method_not_allowed";
            case 415 -> "unsupported_media_type";
            default -> status.is4xxClientError() ? "invalid_request" : "internal_error";
        };
        return ResponseEntity.status(status).headers(headers).body(error(code, message));
    }

    private static ResponseEntity<Object> body(HttpStatus status, String code, String message) {
        return ResponseEntity.status(status).body(error(code, message));
    }

    static Map<String, Object> error(String code, String message) {
        Map<String, Object> b = new LinkedHashMap<>();
        b.put("error", code);
        b.put("message", message);
        b.put("request_id", MDC.get(RequestIdFilter.MDC_KEY));
        return b;
    }
}
