package dev.akdubey.llmobs.api;

import dev.akdubey.llmobs.ingest.Collector;
import dev.akdubey.llmobs.offline.Gate;
import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

/**
 * Turns failures into {@code {"error": "...", "status": n}} answers with the right status code.
 *
 * @author Animesh Kumar Dubey
 */
@RestControllerAdvice
public class ApiExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    @ExceptionHandler(ApiException.class)
    ResponseEntity<Map<String, Object>> api(ApiException e) {
        ResponseEntity.BodyBuilder b = ResponseEntity.status(e.status());
        if (e.retryAfterSeconds() != null) {
            b.header(HttpHeaders.RETRY_AFTER, Long.toString(e.retryAfterSeconds()));
        }
        return b.body(body(e.status(), e.getMessage()));
    }

    @ExceptionHandler(Collector.BadBatchException.class)
    ResponseEntity<Map<String, Object>> badBatch(Collector.BadBatchException e) {
        log.info("batch refused status={} reason={}", e.status(), e.getMessage());
        return ResponseEntity.status(e.status()).body(body(e.status(), e.getMessage()));
    }

    /** Two stored reports that cannot be compared: the request is fine, the data is not. */
    @ExceptionHandler(Gate.BadInputException.class)
    ResponseEntity<Map<String, Object>> notComparable(Gate.BadInputException e) {
        return ResponseEntity.unprocessableEntity().body(body(422, e.getMessage()));
    }

    @ExceptionHandler({IllegalArgumentException.class,
            MissingServletRequestParameterException.class, MethodArgumentTypeMismatchException.class})
    ResponseEntity<Map<String, Object>> badRequest(Exception e) {
        return ResponseEntity.badRequest().body(body(400, e.getMessage()));
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    ResponseEntity<Map<String, Object>> unreadable(HttpMessageNotReadableException e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof WriteRequestFilter.BodyTooLargeException) {
                return ResponseEntity.status(413).body(body(413, t.getMessage()));
            }
        }
        return ResponseEntity.badRequest().body(body(400, "body is not valid JSON"));
    }

    static Map<String, Object> body(int status, String message) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("error", message);
        m.put("status", status);
        return m;
    }
}
