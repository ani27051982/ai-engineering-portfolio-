package dev.akdubey.llmobs.sdk;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import dev.akdubey.llmobs.config.PriceTable;
import dev.akdubey.llmobs.config.SharedFiles;
import dev.akdubey.llmobs.ingest.Collector;
import dev.akdubey.llmobs.ingest.IngestResult;
import dev.akdubey.llmobs.ingest.LlmobsMetrics;
import dev.akdubey.llmobs.ingest.SpanValidator;
import dev.akdubey.llmobs.sdk.llm.InstrumentedLlmClient;
import dev.akdubey.llmobs.sdk.llm.LlmRequest;
import dev.akdubey.llmobs.sdk.llm.StandInModel;
import dev.akdubey.llmobs.sdk.llm.StandInSpec;
import dev.akdubey.llmobs.config.StandInSpecs;
import dev.akdubey.llmobs.store.InMemoryStore;
import dev.akdubey.llmobs.store.StoredSpan;
import dev.akdubey.llmobs.support.Goldens;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.InputStream;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Wire compatibility with the Python SDK. {@code fixtures/spans_from_python_sdk.json} is the batch the Python
 * SDK writes ({@code make sdk-fixture} in the Python build, copied here unchanged): it must validate against the
 * shared {@code span.v1} schema and go through this collector unchanged. The batch this SDK writes must validate
 * against the same schema.
 *
 * @author Animesh Kumar Dubey
 */
class WireCompatTest {

    private final ObjectMapper json = new ObjectMapper();
    private final JsonSchema schema = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012)
            .getSchema(SharedFiles.json("schemas/span.v1.schema.json"));

    private JsonNode pythonBatch() throws Exception {
        try (InputStream in = getClass().getResourceAsStream("/fixtures/spans_from_python_sdk.json")) {
            return json.readTree(in);
        }
    }

    @Test
    void pythonBatchFollowsTheSharedSchemaAndIsAccepted() throws Exception {
        JsonNode batch = pythonBatch();
        assertThat(schema.validate(batch)).isEmpty();
        InMemoryStore store = new InMemoryStore();
        Collector c = new Collector(store, new SpanValidator(), PriceTable.load(),
                new LlmobsMetrics(new SimpleMeterRegistry()), json, Clock.fixed(Instant.EPOCH, ZoneOffset.UTC), null);
        IngestResult r = c.ingest(batch, "py");
        assertThat(r.rejected()).isEmpty();
        assertThat(r.accepted()).isEqualTo(batch.get("spans").size());
        for (JsonNode s : batch.get("spans")) {
            StoredSpan stored = store.span(s.get("span_id").asText()).orElseThrow();
            // Every wire field survives the round trip into this build's model.
            ObjectNode back = SpanWire.toJson(json, stored.span());
            assertThat(back.get("trace_id")).isEqualTo(s.get("trace_id"));
            assertThat(back.get("parent_span_id")).isEqualTo(s.get("parent_span_id"));
            assertThat(back.get("start_time_unix_nano").asLong()).isEqualTo(s.get("start_time_unix_nano").asLong());
            assertThat(back.get("status")).isEqualTo(s.get("status"));
            assertThat(Goldens.differences(s.get("attributes"), back.get("attributes").deepCopy(), Set.of()))
                    .as("attributes of %s", s.get("span_id")).allMatch(d -> d.endsWith("only in second"));
            if ("llm".equals(stored.span().kind()) && !stored.isError()) {
                assertThat(stored.costUsd()).isNotNull();
            }
        }
        assertThat(store.spanCount()).isEqualTo(batch.get("spans").size());
    }

    @Test
    void javaBatchFollowsTheSharedSchema() {
        InMemorySpanExporter exporter = new InMemorySpanExporter();
        TimeSource.Simulated clock = new TimeSource.Simulated(Instant.parse("2026-12-01T09:00:00Z"));
        Tracer tracer = new Tracer(exporter, clock, IdGenerator.deterministic("wire"), new Redactor(),
                Map.of(Attr.APP, "support-bot"));
        StandInSpec spec = StandInSpecs.load();
        InstrumentedLlmClient client = new InstrumentedLlmClient(new StandInModel(spec, "pro", clock::advance), tracer);
        tracer.inSpan("agent support-bot", "agent", root -> {
            root.setUser("customer-42");
            Span tool = tracer.startSpan("tool lookup_order", "tool");
            tool.setAttribute(Attr.TOOL_NAME, "lookup_order");
            tool.end();
            return client.chat("support.answer", new LlmRequest("standin-pro", null,
                    "Where is order BF-2041? Call me at 555-201-3344.", null, 256, 0.0,
                    Map.of("item_id", "sup-01", "route", "support.answer", "nonce", "w", "reference",
                            "Order BF-2041 shipped.")));
        });
        List<SpanData> spans = exporter.spans();
        JsonNode batch = SpanWire.batch(json, SpanWire.resource("wire-test"), spans);
        assertThat(schema.validate(batch)).isEmpty();
        assertThat(batch.path("resource").path("sdk.name").asText()).isEqualTo("llmobs-java");
        JsonNode llm = batch.get("spans").get(1);
        assertThat(llm.path("attributes").path("gen_ai.prompt").asText()).doesNotContain("555-201-3344");
        assertThat(batch.get("spans").get(2).path("attributes").path("user.id").asText()).matches("[0-9a-f]{16}");
    }
}
