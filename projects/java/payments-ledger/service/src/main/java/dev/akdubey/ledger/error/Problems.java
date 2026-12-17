package dev.akdubey.ledger.error;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.ledger.idempotency.StoredResponse;
import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.MDC;

/**
 * Renders RFC 7807 problem documents. One place, used by the exception handler and by the idempotency layer (which
 * stores 4xx problems so a retried request gets the very same body).
 *
 * <pre>{"type": "urn:payments-ledger:problem:illegal_transition", "title": "...", "status": 409,
 *  "detail": "...", "code": "illegal_transition", "instance": "/v1/payments/pay_1/capture",
 *  "request_id": "...", "from_state": "VOIDED", ...}</pre>
 *
 * @author Animesh Kumar Dubey
 */
public final class Problems {

    public static final String MEDIA_TYPE = "application/problem+json";

    private final ObjectMapper mapper;

    public Problems(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public Map<String, Object> body(ErrorCode code, String detail, String instance, Map<String, Object> extra) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("type", code.type());
        body.put("title", code.title());
        body.put("status", code.status().value());
        body.put("detail", detail);
        body.put("code", code.code());
        body.put("instance", instance);
        String requestId = MDC.get("request_id");
        if (requestId != null) {
            body.put("request_id", requestId);
        }
        extra.forEach(body::putIfAbsent);
        return body;
    }

    public StoredResponse render(LedgerException e, String instance) {
        return render(e.code(), e.getMessage(), instance, e.properties());
    }

    public StoredResponse render(ErrorCode code, String detail, String instance, Map<String, Object> extra) {
        try {
            return new StoredResponse(code.status().value(),
                    mapper.writeValueAsString(body(code, detail, instance, extra)));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("cannot render problem", e);
        }
    }
}
