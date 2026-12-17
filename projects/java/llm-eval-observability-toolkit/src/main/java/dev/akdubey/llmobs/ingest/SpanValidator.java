package dev.akdubey.llmobs.ingest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import dev.akdubey.llmobs.config.SharedFiles;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * Validates span batches against {@code schemas/span.v1.schema.json}. The envelope (resource, the spans array)
 * is checked as a whole; each span is checked on its own against {@code $defs/span}, so one bad span is rejected
 * with its reasons while the rest of the batch is accepted. Checks the schema cannot express are applied here with
 * the reason texts named in the schema's description.
 *
 * @author Animesh Kumar Dubey
 */
public final class SpanValidator {

    public static final int MAX_SPANS = 1000;

    private final JsonSchema envelope;
    private final JsonSchema span;

    public SpanValidator() {
        this(SharedFiles.json("schemas/span.v1.schema.json"));
    }

    public SpanValidator(JsonNode schema) {
        JsonSchemaFactory factory = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012);
        // The envelope schema: the same file with the span items left unchecked.
        ObjectNode env = schema.deepCopy();
        ((ObjectNode) env.path("properties")).putObject("spans").put("type", "array");
        this.envelope = factory.getSchema(env);
        // The span schema: the file's $defs with $defs/span as the root.
        ObjectNode one = schema.deepCopy();
        one.remove(List.of("required", "properties", "additionalProperties", "title", "description", "type"));
        one.put("$ref", "#/$defs/span");
        this.span = factory.getSchema(one);
    }

    /** Envelope errors; empty when the batch may be processed span by span. */
    public List<String> validateEnvelope(JsonNode body) {
        return messages(envelope.validate(body));
    }

    /** Reasons the span is rejected; empty when it is valid. */
    public List<String> validateSpan(JsonNode node) {
        List<String> errors = messages(span.validate(node));
        if (!errors.isEmpty()) {
            return errors;
        }
        if (node.path("end_time_unix_nano").asLong() < node.path("start_time_unix_nano").asLong()) {
            errors.add("end_time_unix_nano is before start_time_unix_nano");
        }
        if (node.path("span_id").asText().equals(node.path("parent_span_id").asText(null))) {
            errors.add("parent_span_id equals span_id");
        }
        JsonNode attrs = node.path("attributes");
        if ("llm".equals(node.path("kind").asText()) && "OK".equals(node.path("status").path("code").asText())
                && (!attrs.has("gen_ai.usage.input_tokens") || !attrs.has("gen_ai.usage.output_tokens"))) {
            errors.add("llm span with status OK needs gen_ai.usage.input_tokens and gen_ai.usage.output_tokens");
        }
        return errors;
    }

    private static List<String> messages(Set<ValidationMessage> found) {
        Set<String> sorted = new TreeSet<>();
        found.forEach(m -> sorted.add(m.getMessage()));
        return new ArrayList<>(sorted);
    }
}
