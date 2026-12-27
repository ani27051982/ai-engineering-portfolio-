package dev.akdubey.ledger.error;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A domain or request error that maps to one RFC 7807 problem response. Business code throws it; the web layer
 * renders it, and the idempotency layer stores the rendered response for 4xx codes so a retry gets the same answer.
 *
 * @author Animesh Kumar Dubey
 */
public class LedgerException extends RuntimeException {

    private final ErrorCode code;
    private final Map<String, Object> properties;

    public LedgerException(ErrorCode code, String detail) {
        this(code, detail, Map.of());
    }

    public LedgerException(ErrorCode code, String detail, Map<String, Object> properties) {
        super(detail);
        this.code = code;
        this.properties = Collections.unmodifiableMap(new LinkedHashMap<>(properties));
    }

    public ErrorCode code() {
        return code;
    }

    /** Extra members of the problem body, for example {@code from_state} and {@code to_state}. */
    public Map<String, Object> properties() {
        return properties;
    }

    public static LedgerException notFound(String what, String id) {
        return new LedgerException(ErrorCode.NOT_FOUND, what + " " + id + " does not exist");
    }

    public static LedgerException validation(String detail) {
        return new LedgerException(ErrorCode.VALIDATION_FAILED, detail);
    }

    /** Refuses text with a NUL character: Postgres cannot store one, so the write could never succeed. */
    public static void requireStorable(String value, String field) {
        if (value != null && value.indexOf('\0') >= 0) {
            throw validation(field + " must not contain a NUL character");
        }
    }
}
