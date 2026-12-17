package dev.akdubey.llmobs.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import dev.akdubey.llmobs.config.SharedFiles;
import dev.akdubey.llmobs.sdk.SpanWire;
import dev.akdubey.llmobs.store.StoredSpan;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Set;
import java.util.TreeSet;

/**
 * Reads {@code <prefix>.spans.v1} records ({@code schemas/span.ingested.v1.schema.json}) back into stored spans,
 * rejecting anything that does not match the schema, the {@code schema-version} header or the record key as poison.
 *
 * @author Animesh Kumar Dubey
 */
public final class SpanMessages {

    private final ObjectMapper json;
    private final JsonSchema schema;

    public SpanMessages(ObjectMapper json) {
        this.json = json;
        this.schema = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012)
                .getSchema(SharedFiles.json("schemas/span.ingested.v1.schema.json"));
    }

    public StoredSpan parse(String key, String schemaVersion, String value) {
        if (!"1".equals(schemaVersion)) {
            throw new PoisonMessageException("unsupported schema-version header: " + schemaVersion);
        }
        if (value == null) {
            throw new PoisonMessageException("record has no value");
        }
        JsonNode n;
        try {
            n = json.readTree(value);
        } catch (Exception e) {
            throw new PoisonMessageException("value is not JSON");
        }
        Set<String> errors = new TreeSet<>();
        for (ValidationMessage m : schema.validate(n)) {
            errors.add(m.getMessage());
        }
        if (!errors.isEmpty()) {
            throw new PoisonMessageException("schema violations: " + errors);
        }
        JsonNode span = n.get("span");
        if (key == null || !key.equals(span.path("trace_id").asText())) {
            throw new PoisonMessageException("record key '" + key + "' is not the span's trace id");
        }
        return new StoredSpan(SpanWire.fromJson(span), text(n, "app"), text(n, "route"), text(n, "model"),
                n.path("cost_usd").isNumber() ? new BigDecimal(n.get("cost_usd").asText()) : null,
                Instant.parse(n.path("received_at").asText()));
    }

    private static String text(JsonNode n, String field) {
        return n.hasNonNull(field) ? n.get(field).asText() : null;
    }
}
