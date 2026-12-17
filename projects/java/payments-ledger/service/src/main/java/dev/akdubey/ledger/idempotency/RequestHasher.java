package dev.akdubey.ledger.idempotency;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.ledger.ledger.AccountIds;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;

/**
 * SHA-256 of a request body in canonical form, so the same request sent with keys in another order or other
 * whitespace hashes the same. JSON objects get their keys sorted recursively and are written compactly;
 * other bodies (CSV) are hashed as raw bytes.
 *
 * @author Animesh Kumar Dubey
 */
public final class RequestHasher {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private RequestHasher() {
    }

    public static String hashJson(String body) {
        if (body == null || body.isBlank()) {
            return hashBytes(new byte[0]);
        }
        try {
            return hashBytes(MAPPER.writeValueAsBytes(canonical(MAPPER.readTree(body))));
        } catch (JsonProcessingException e) {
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
            node.fieldNames().forEachRemaining(names::add);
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
