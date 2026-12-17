package dev.akdubey.regrag.events;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import dev.akdubey.regrag.pipeline.Citation;
import dev.akdubey.regrag.service.AskResponse;
import dev.akdubey.regrag.service.HitView;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.List;
import java.util.Set;

/**
 * Builds and validates {@code <prefix>.answers.v1} events (schema {@code schemas/regrag.answers.v1.json}). The event
 * carries ids, ranks and the refusal reason, never the question or the answer text, so downstream consumers cannot
 * leak what was asked. Validated on produce and on consume.
 *
 * @author Animesh Kumar Dubey
 */
public final class AnswerEvents {

    public static final String SCHEMA_RESOURCE = "/schemas/regrag.answers.v1.json";

    private final ObjectMapper json;
    private final JsonSchema schema;

    public AnswerEvents(ObjectMapper json) {
        this.json = json;
        try (InputStream in = AnswerEvents.class.getResourceAsStream(SCHEMA_RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException("missing " + SCHEMA_RESOURCE);
            }
            this.schema = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012).getSchema(in);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public ObjectNode build(AskResponse r, Instant at) {
        ObjectNode e = json.createObjectNode();
        e.put("event_id", r.requestId());
        e.put("schema_version", 1);
        e.put("request_id", r.requestId());
        e.put("occurred_at", at.toString());
        e.put("refused", r.refused());
        e.put("refusal_reason", r.refusalReason());
        e.put("as_of", r.asOf().toString());
        e.put("mode", r.mode());
        e.put("corpus_version", r.corpusVersion());
        e.put("generator", r.generator());
        e.put("latency_ms", Math.round(r.latencyMs() * 1000) / 1000.0);
        ArrayNode retrieved = e.putArray("retrieved");
        for (HitView h : r.retrieval()) {
            retrieved.addObject().put("chunk_id", h.chunkId()).put("doc_id", h.docId()).put("version", h.version())
                    .put("section", h.section()).put("rank", h.rank());
        }
        ArrayNode cited = e.putArray("cited");
        for (Citation c : r.citations()) {
            cited.addObject().put("chunk_id", c.chunkId()).put("doc_id", c.docId()).put("version", c.version())
                    .put("section", c.section());
        }
        return e;
    }

    /** @return the violations, empty when valid */
    public List<String> validate(JsonNode event) {
        Set<ValidationMessage> errors = schema.validate(event);
        return errors.stream().map(ValidationMessage::getMessage).sorted().toList();
    }
}
