package dev.akdubey.ledger.events;

import com.networknt.schema.Error;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.stream.Collectors;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.json.JsonMapper;

/**
 * Encodes and decodes payment events and validates every one against schemas/payment-events.v1.schema.json, on
 * produce (when the outbox row is written) and on consume.
 *
 * @author Animesh Kumar Dubey
 */
public class EventCodec {

    public static final String SCHEMA = "schemas/payment-events.v1.schema.json";

    private final ObjectMapper mapper = JsonMapper.builder()
            .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .disable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
            .build();
    private final Schema schema;

    public EventCodec() {
        SchemaRegistry registry = SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12);
        try (InputStream in = EventCodec.class.getClassLoader().getResourceAsStream(SCHEMA)) {
            if (in == null) {
                throw new IllegalStateException("Schema not on the classpath: " + SCHEMA);
            }
            this.schema = registry.getSchema(in);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public String encode(PaymentEventMessage message) {
        JsonNode node = mapper.valueToTree(message);
        validate(node);
        try {
            return mapper.writeValueAsString(node);
        } catch (JacksonException e) {
            throw new IllegalStateException(e);
        }
    }

    public PaymentEventMessage decode(String json) {
        JsonNode node;
        try {
            node = mapper.readTree(json);
        } catch (JacksonException e) {
            throw new InvalidMessageException("not JSON: " + e.getOriginalMessage());
        }
        if (node == null || !node.isObject()) {
            throw new InvalidMessageException("payment event must be a JSON object");
        }
        validate(node);
        return mapper.convertValue(node, PaymentEventMessage.class);
    }

    private void validate(JsonNode node) {
        List<Error> errors = schema.validate(node);
        if (!errors.isEmpty()) {
            throw new InvalidMessageException("payment event breaks " + SCHEMA + ": "
                    + errors.stream().map(Error::toString).sorted().collect(Collectors.joining("; ")));
        }
    }
}
