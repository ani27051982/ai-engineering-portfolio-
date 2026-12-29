package dev.akdubey.llmobs.ingest;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import dev.akdubey.llmobs.config.SharedFiles;
import dev.akdubey.llmobs.sdk.Text;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;

/**
 * Validates span batches against {@code schemas/span.v1.schema.json}. The envelope (resource, the spans array)
 * is checked as a whole; each span is checked on its own against {@code $defs/span}, so one bad span is rejected
 * with its reasons while the rest of the batch is accepted. Checks the schema cannot express are applied here with
 * the reason texts named in the schema's description; among them is everything Postgres would refuse, because one
 * such span would fail the insert of the whole batch.
 *
 * @author Animesh Kumar Dubey
 */
public final class SpanValidator {

    public static final int MAX_SPANS = 1000;
    /** One span as compact JSON in UTF-8; leaves room for the message around it under Kafka's 1 MB default. */
    public static final int MAX_SPAN_BYTES = 900_000;

    private static final Pattern HEX32 = Pattern.compile("[0-9a-f]{32}");
    private static final Pattern HEX16 = Pattern.compile("[0-9a-f]{16}");

    private final ObjectMapper json = new ObjectMapper();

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
        List<String> errors = messages(envelope.validate(body));
        if (errors.isEmpty()) {
            storable("resource", body.path("resource"), errors);
        }
        return errors;
    }

    /** Reasons the span is rejected; empty when it is valid. */
    public List<String> validateSpan(JsonNode node) {
        List<String> errors = messages(span.validate(node));
        if (!errors.isEmpty()) {
            return errors;
        }
        storable("span", node, errors);
        // A pattern's $ also matches before a final line break, so the ids are matched as a whole here.
        if (!HEX32.matcher(node.path("trace_id").asText()).matches()) {
            errors.add("trace_id is not 32 lower-case hex characters");
        }
        if (!HEX16.matcher(node.path("span_id").asText()).matches()) {
            errors.add("span_id is not 16 lower-case hex characters");
        }
        if (node.hasNonNull("parent_span_id") && !HEX16.matcher(node.path("parent_span_id").asText()).matches()) {
            errors.add("parent_span_id is not 16 lower-case hex characters");
        }
        if (!errors.isEmpty()) {
            return errors;
        }
        int bytes = size(node);
        if (bytes > MAX_SPAN_BYTES) {
            errors.add("span is " + bytes + " bytes as JSON, at most " + MAX_SPAN_BYTES + " are stored");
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

    /** Reasons Postgres would refuse a JSON document; empty when it can be stored. */
    public static List<String> unstorable(String path, JsonNode document) {
        List<String> errors = new ArrayList<>();
        storable(path, document, errors);
        return errors;
    }

    /** Adds a reason for every value that JSON allows and Postgres (jsonb, text) does not. */
    private static void storable(String path, JsonNode n, List<String> errors) {
        if (n.isTextual()) {
            String bad = Text.unstorable(n.asText());
            if (bad != null) {
                errors.add(path + " holds " + bad);
            }
        } else if (n.isNumber() && !Double.isFinite(n.doubleValue())) {
            errors.add(path + " is not a finite number");
        } else if (n.isObject()) {
            n.fields().forEachRemaining(e -> {
                String bad = Text.unstorable(e.getKey());
                if (bad != null || e.getKey().endsWith("\n")) {
                    errors.add(path + " has a key that holds " + (bad == null ? "a line break" : bad));
                } else {
                    storable(path + "." + e.getKey(), e.getValue(), errors);
                }
            });
        } else if (n.isArray()) {
            for (int i = 0; i < n.size(); i++) {
                storable(path + "[" + i + "]", n.get(i), errors);
            }
        }
    }

    private int size(JsonNode node) {
        try {
            // Not writeValueAsBytes: it writes a character outside the BMP as two escapes, 12 bytes instead of 4.
            return json.writeValueAsString(node).getBytes(StandardCharsets.UTF_8).length;
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private static List<String> messages(Set<ValidationMessage> found) {
        Set<String> sorted = new TreeSet<>();
        found.forEach(m -> sorted.add(m.getMessage()));
        return new ArrayList<>(sorted);
    }
}
