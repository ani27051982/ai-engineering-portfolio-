package dev.akdubey.ledger.api;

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
        try {
            return mapper.readValue(body == null || body.isBlank() ? "{}" : body, type);
        } catch (Exception e) {
            throw new LedgerException(ErrorCode.MALFORMED_REQUEST, "request body is not valid JSON for this call: "
                    + e.getMessage().lines().findFirst().orElse(""));
        }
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
