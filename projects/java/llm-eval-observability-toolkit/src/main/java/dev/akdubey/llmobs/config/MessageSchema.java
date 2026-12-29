package dev.akdubey.llmobs.config;

import com.fasterxml.jackson.databind.JsonNode;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import java.util.Set;
import java.util.TreeSet;

/**
 * The JSON Schema of one Kafka message. Producers check a message before it is written to the outbox and consumers
 * after they read it, so both sides hold to the same file.
 *
 * @author Animesh Kumar Dubey
 */
public final class MessageSchema {

    private final String file;
    private final JsonSchema schema;

    public MessageSchema(String file) {
        this.file = file;
        this.schema = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012).getSchema(SharedFiles.json(file));
    }

    /** What is wrong with the message, sorted; empty when it is valid. */
    public Set<String> errors(JsonNode message) {
        Set<String> errors = new TreeSet<>();
        for (ValidationMessage m : schema.validate(message)) {
            errors.add(m.getMessage());
        }
        return errors;
    }

    /** Throws when a message this service built does not match its schema: a bug, not bad input. */
    public void check(JsonNode message) {
        Set<String> errors = errors(message);
        if (!errors.isEmpty()) {
            throw new IllegalStateException("message does not match " + file + ": " + errors);
        }
    }
}
