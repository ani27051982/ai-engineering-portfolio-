package dev.akdubey.llmgateway.usage;

import com.fasterxml.jackson.databind.JsonNode;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Set;

/**
 * JSON Schema validation of {@code gateway.usage} records, on produce and on consume. The schema
 * files live in {@code schemas/} at the project root and are packaged on the classpath.
 *
 * @author Animesh Kumar Dubey
 */
public final class UsageSchema {

    public static final String RESOURCE = "/schemas/gateway.usage.v1.json";

    private final JsonSchema schema;

    public UsageSchema() {
        try (InputStream in = UsageSchema.class.getResourceAsStream(RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException("missing " + RESOURCE);
            }
            this.schema = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012).getSchema(in);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** @return the violations, empty when valid */
    public List<String> validate(JsonNode value) {
        Set<ValidationMessage> errors = schema.validate(value);
        return errors.stream().map(ValidationMessage::getMessage).sorted().toList();
    }
}
