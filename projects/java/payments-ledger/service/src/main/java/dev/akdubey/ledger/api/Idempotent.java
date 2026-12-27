package dev.akdubey.ledger.api;

import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.LedgerException;
import dev.akdubey.ledger.idempotency.IdempotencyService;
import dev.akdubey.ledger.idempotency.RequestHasher;
import jakarta.servlet.http.HttpServletRequest;
import java.util.function.Supplier;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;

/**
 * Controller side of idempotency: checks the {@code Idempotency-Key} header, parses and hashes the body, runs the
 * handler through {@link IdempotencyService} and adds {@code Idempotent-Replayed: true} to replays.
 *
 * @author Animesh Kumar Dubey
 */
@Component
public class Idempotent {

    public static final String KEY_HEADER = "Idempotency-Key";
    public static final String REPLAYED_HEADER = "Idempotent-Replayed";
    /** Scope of keys that belong to no merchant: accounts, merchants and reconciliations. */
    public static final String PLATFORM_SCOPE = "_platform";

    private final IdempotencyService service;
    private final ObjectMapper mapper;

    public Idempotent(IdempotencyService service, ObjectMapper mapper) {
        this.service = service;
        this.mapper = mapper;
    }

    /** Parses a JSON body into {@code type}; an empty body becomes an empty object. */
    public <T> T parse(String body, Class<T> type) {
        T parsed;
        try {
            parsed = mapper.readValue(body == null || body.isBlank() ? "{}" : body, type);
        } catch (JsonMappingException e) {
            // A value of the wrong type: name the field. Jackson's text ends with advice for the service's developer.
            String field = e.getPath().isEmpty() ? "" : e.getPath().get(0).getFieldName() + ": ";
            throw malformed(field + firstLine(e).replaceFirst(" \\(but could if coercion.*", ""));
        } catch (Exception e) {
            throw malformed(firstLine(e));
        }
        if (parsed == null) { // the JSON literal null
            throw new LedgerException(ErrorCode.MALFORMED_REQUEST, "request body must be a JSON object");
        }
        return parsed;
    }

    private static String firstLine(Exception e) {
        return e.getMessage().lines().findFirst().orElse("");
    }

    private static LedgerException malformed(String detail) {
        return new LedgerException(ErrorCode.MALFORMED_REQUEST, "request body is not valid JSON for this call: "
                + detail);
    }

    public ResponseEntity<String> json(String scope, String key, HttpServletRequest request, String body,
                                       Supplier<IdempotencyService.Result> handler) {
        return run(scope, key, request, RequestHasher.hashJson(body), handler);
    }

    public ResponseEntity<String> bytes(String scope, String key, HttpServletRequest request, byte[] body,
                                        Supplier<IdempotencyService.Result> handler) {
        return run(scope, key, request, RequestHasher.hashBytes(body), handler);
    }

    private ResponseEntity<String> run(String scope, String key, HttpServletRequest request, String hash,
                                       Supplier<IdempotencyService.Result> handler) {
        IdempotencyService.Outcome outcome = service.execute(new IdempotencyService.Request(scope,
                IdempotencyService.requireKey(key), request.getMethod(), request.getRequestURI(), hash), handler);
        ResponseEntity<String> response = ApiExceptionHandler.respond(outcome.response());
        if (!outcome.replayed()) {
            return response;
        }
        return ResponseEntity.status(response.getStatusCode()).headers(response.getHeaders())
                .header(REPLAYED_HEADER, "true").body(response.getBody());
    }
}
