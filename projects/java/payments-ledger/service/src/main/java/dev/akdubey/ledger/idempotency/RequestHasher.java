package dev.akdubey.ledger.idempotency;

import dev.akdubey.ledger.ledger.AccountIds;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * SHA-256 of a request body in canonical form, so the same request sent with keys in another order or other
 * whitespace hashes the same. JSON objects get their keys sorted recursively and are written compactly;
 * other bodies (CSV) are hashed as raw bytes.
 *
 * @author Animesh Kumar Dubey
 */
public final class RequestHasher {

    /** Text after the JSON is ignored, as when the first keys were stored. */
    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    private RequestHasher() {
    }

    public static String hashJson(String body) {
        if (body == null || body.isBlank()) {
            return hashBytes(new byte[0]);
        }
        try {
            return hashBytes(MAPPER.writeValueAsBytes(canonical(MAPPER.readTree(body))));
        } catch (JacksonException e) {
            // Not JSON: hash the raw text; the request itself is rejected later as malformed.
            return hashBytes(body.getBytes(StandardCharsets.UTF_8));
        }
    }

    public static String hashBytes(byte[] body) {
        return HexFormat.of().formatHex(AccountIds.sha256(body));
    }

    static JsonNode canonical(JsonNode node) {
        if (node.isObject()) {
            ObjectNode sorted = JsonNodeFactory.instance.objectNode();
            List<String> names = new ArrayList<>();
            names.addAll(node.propertyNames());
            Collections.sort(names);
            for (String name : names) {
                sorted.set(name, canonical(node.get(name)));
            }
            return sorted;
        }
        if (node.isArray()) {
            ArrayNode array = JsonNodeFactory.instance.arrayNode();
            node.forEach(child -> array.add(canonical(child)));
            return array;
        }
        return node;
    }
}
