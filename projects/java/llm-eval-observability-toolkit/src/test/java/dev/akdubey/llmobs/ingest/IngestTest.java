package dev.akdubey.llmobs.ingest;

import static dev.akdubey.llmobs.support.TestSpans.batch;
import static dev.akdubey.llmobs.support.TestSpans.error;
import static dev.akdubey.llmobs.support.TestSpans.llm;
import static dev.akdubey.llmobs.support.TestSpans.span;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.llmobs.config.PriceTable;
import dev.akdubey.llmobs.kafka.SpanMessages;
import dev.akdubey.llmobs.store.InMemoryStore;
import dev.akdubey.llmobs.store.OutboxMessage;
import dev.akdubey.llmobs.store.Store;
import dev.akdubey.llmobs.store.StoredSpan;
import dev.akdubey.llmobs.support.TestSpans;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Validation, pricing, idempotent storage, metrics and the outbox message of the ingest path.
 *
 * @author Animesh Kumar Dubey
 */
class IngestTest {

    private static final String T = "4bf92f3577b34da6a3ce929d0e0e4736";
    private final ObjectMapper json = new ObjectMapper();
    private final InMemoryStore store = new InMemoryStore();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final Clock clock = Clock.fixed(Instant.parse("2026-12-01T12:00:00Z"), ZoneOffset.UTC);

    private Collector collector(String topic) {
        return new Collector(store, new SpanValidator(), PriceTable.load(), new LlmobsMetrics(registry), json, clock,
                topic);
    }

    @Test
    void priceTableComputesDecimalCostAndKnowsNothingElse() {
        PriceTable p = PriceTable.load();
        assertThat(p.cost("standin-pro", 1000, 200)).isEqualByComparingTo("0.0045");
        assertThat(p.cost("standin-lite", 333, 77)).isEqualByComparingTo(new BigDecimal("0.00009615"));
        assertThat(p.cost("unknown-model", 1, 1)).isNull();
    }

    @Test
    void acceptsValidSpansAndPricesLlmSpans() {
        List<StoredSpan> seen = new ArrayList<>();
        Collector c = collector(null);
        c.setListener(seen::addAll);
        IngestResult r = c.ingest(batch(span(T, "00f067aa0ba902b7", null, "agent support-bot", "agent", 0, 1500),
                llm(T, "00f067aa0ba902b8", "00f067aa0ba902b7", "support.answer", "standin-pro", 20, 1400, "Hello")),
                "cid-1");
        assertThat(r.accepted()).isEqualTo(2);
        assertThat(r.rejected()).isEmpty();
        StoredSpan s = store.span("00f067aa0ba902b8").orElseThrow();
        assertThat(s.costUsd()).isEqualByComparingTo("0.0045");
        assertThat(s.app()).isEqualTo("support-bot");
        assertThat(s.route()).isEqualTo("support.answer");
        assertThat(s.span().attribute("service.name")).isEqualTo("test-service");
        assertThat(store.span("00f067aa0ba902b7").orElseThrow().app()).isEqualTo("test-service");
        assertThat(seen).hasSize(2);
        assertThat(registry.get("llmobs.spans.ingested").tag("route", "support.answer").counter().count()).isEqualTo(1);
        assertThat(registry.get("llmobs.cost.usd").counter().count()).isEqualTo(0.0045);
    }

    @Test
    void ingestIsIdempotentBySpanId() {
        Collector c = collector(null);
        ObjectNode one = llm(T, "00f067aa0ba902b8", null, "support.answer", "standin-pro", 0, 100, "a");
        assertThat(c.ingest(batch(one), "1").accepted()).isEqualTo(1);
        IngestResult again = c.ingest(batch(one.deepCopy(), one.deepCopy()), "2");
        assertThat(again.accepted()).isZero();
        assertThat(again.duplicates()).isEqualTo(2);
        assertThat(store.spanCount()).isEqualTo(1);
        assertThat(registry.get("llmobs.spans.duplicate").counter().count()).isEqualTo(2);
    }

    @Test
    void rejectsBadSpansWithReasonsAndKeepsTheRest() {
        ObjectNode badId = llm("XYZ", "00f067aa0ba902b1", null, "r", "standin-pro", 0, 10, "a");
        ObjectNode backwards = llm(T, "00f067aa0ba902b2", null, "r", "standin-pro", 0, 10, "a");
        backwards.put("end_time_unix_nano", backwards.path("start_time_unix_nano").asLong() - 1);
        ObjectNode noUsage = llm(T, "00f067aa0ba902b3", null, "r", "standin-pro", 0, 10, "a");
        ((ObjectNode) noUsage.get("attributes")).remove("gen_ai.usage.output_tokens");
        ObjectNode selfParent = span(T, "00f067aa0ba902b4", "00f067aa0ba902b4", "x", "chain", 0, 1);
        ObjectNode badKind = span(T, "00f067aa0ba902b5", null, "x", "workflow", 0, 1);
        ObjectNode good = llm(T, "00f067aa0ba902b6", null, "r", "standin-pro", 0, 10, "a");
        IngestResult r = collector(null).ingest(batch(badId, backwards, noUsage, selfParent, badKind, good), "c");
        assertThat(r.accepted()).isEqualTo(1);
        assertThat(r.rejected()).extracting(IngestResult.Rejected::index).containsExactly(0, 1, 2, 3, 4);
        assertThat(r.rejected().get(1).errors()).containsExactly("end_time_unix_nano is before start_time_unix_nano");
        assertThat(r.rejected().get(2).errors().getFirst()).contains("gen_ai.usage.output_tokens");
        assertThat(r.rejected().get(3).errors()).containsExactly("parent_span_id equals span_id");
        assertThat(r.rejected().get(0).errors()).isNotEmpty();
    }

    @Test
    void errorSpansNeedNoUsageAndUnknownModelsStayUnpriced() {
        Collector c = collector(null);
        c.ingest(batch(error(llm(T, "00f067aa0ba902b8", null, "r", "standin-pro", 0, 120, null), "rate_limit"),
                llm(T, "00f067aa0ba902b9", null, "r", "mystery-model", 0, 120, "x")), "c");
        assertThat(store.span("00f067aa0ba902b8").orElseThrow().isError()).isTrue();
        assertThat(store.span("00f067aa0ba902b9").orElseThrow().costUsd()).isNull();
        // The label stays "other" for a model outside the price table; the stored span keeps the name.
        assertThat(registry.get("llmobs.unpriced.spans").tag("model", "other").counter().count()).isEqualTo(1);
        assertThat(store.span("00f067aa0ba902b9").orElseThrow().model()).isEqualTo("mystery-model");
    }

    @Test
    void refusesBodiesThatAreNotBatches() {
        Collector c = collector(null);
        assertThatThrownBy(() -> c.ingest(json.createArrayNode(), "c"))
                .isInstanceOfSatisfying(Collector.BadBatchException.class, e -> assertThat(e.status()).isEqualTo(400));
        ObjectNode big = batch();
        for (int i = 0; i < 1001; i++) {
            big.withArray("spans").add(span(T, TestSpans.hex(i + 1, 16), null, "s", "chain", 0, 1));
        }
        assertThatThrownBy(() -> c.ingest(big, "c"))
                .isInstanceOfSatisfying(Collector.BadBatchException.class, e -> assertThat(e.status()).isEqualTo(413));
        ObjectNode extra = batch();
        extra.put("unexpected", true);
        assertThatThrownBy(() -> c.ingest(extra, "c")).isInstanceOf(Collector.BadBatchException.class);
    }

    @Test
    void outboxMessageIsTheSharedIngestedSchemaKeyedByTrace() throws Exception {
        collector("llmobs-java.spans.v1").ingest(batch(
                llm(T, "00f067aa0ba902b8", null, "support.answer", "standin-pro", 0, 100, "a")), "cid-9");
        List<OutboxMessage> sent = new ArrayList<>();
        store.relayOutbox(10, b -> {
            sent.addAll(b);
            return Store.Relayed.published(b);
        });
        assertThat(sent).hasSize(1);
        OutboxMessage m = sent.getFirst();
        assertThat(m.topic()).isEqualTo("llmobs-java.spans.v1");
        assertThat(m.key()).isEqualTo(T);
        assertThat(m.headers()).containsEntry("schema-version", "1").containsEntry("correlation-id", "cid-9");
        StoredSpan back = new SpanMessages(json).parse(m.key(), "1", m.payload());
        assertThat(back.costUsd()).isEqualByComparingTo("0.0045");
        JsonNode payload = json.readTree(m.payload());
        assertThat(payload.path("duration_ms").asDouble()).isEqualTo(100.0);
        assertThat(store.outboxPending()).isZero();
    }

    @Test
    void localRateLimiterRefillsOverTime() {
        long[] now = {0};
        LocalRateLimiter l = new LocalRateLimiter(2, 2, () -> now[0]);
        assertThat(l.tryAcquire("k")).isZero();
        assertThat(l.tryAcquire("k")).isZero();
        assertThat(l.tryAcquire("k")).isEqualTo(1);
        assertThat(l.tryAcquire("other")).isZero();
        now[0] += 500_000_000L;
        assertThat(l.tryAcquire("k")).isZero();
    }

    @Test
    void labelsFromClientsStayFew() {
        Collector c = collector(null);
        for (int b = 0; b < 3; b++) {
            ObjectNode batch = batch();
            for (int i = 0; i < 100; i++) {
                ObjectNode s = llm(T, TestSpans.hex(1000 * (b + 1) + i, 16), null, "route-" + b + "-" + i,
                        "model-" + b + "-" + i, 0, 10, "a");
                ((ObjectNode) s.get("attributes")).put("app.name", "app-" + b + "-" + i);
                batch.withArray("spans").add(s);
            }
            assertThat(c.ingest(batch, "c").accepted()).isEqualTo(100);
        }
        assertThat(registry.find("llmobs.spans.ingested").counters()).hasSize(51);
        assertThat(registry.find("llmobs.llm.latency").timers()).hasSize(1);
        assertThat(registry.get("llmobs.spans.ingested").tag("app", "other").counter().count()).isEqualTo(250);
        assertThat(registry.get("llmobs.spans.ingested").tag("app", "app-0-0").counter().count()).isEqualTo(1);
    }

    @Test
    void outboxPendingGaugeKeepsReadingAfterGarbageCollection() {
        LlmobsMetrics metrics = new LlmobsMetrics(registry);
        metrics.outboxPending(() -> 7);
        System.gc();
        assertThat(registry.get("llmobs.outbox.pending").gauge().value()).isEqualTo(7.0);
    }

    @Test
    void aSpanPostgresCouldNotStoreIsRefusedOnItsOwn() throws Exception {
        List<ObjectNode> bad = new ArrayList<>();
        for (int i = 0; i < 9; i++) {
            bad.add(llm(T, TestSpans.hex(i + 1, 16), null, "r", "standin-pro", 0, 10, "a"));
        }
        ((ObjectNode) bad.get(0).get("attributes")).put("gen_ai.completion", "a\0b");
        ((ObjectNode) bad.get(1).get("attributes")).put("k\0ey", "x");
        ((ObjectNode) bad.get(2).get("attributes")).put("gen_ai.prompt", "half \uD83D pair");
        ((ObjectNode) bad.get(3).get("attributes")).put("gen_ai.usage.output_tokens", 1_000_000_000_000_000_000L);
        bad.get(4).put("trace_id", T + "\n");
        bad.get(5).set("end_time_unix_nano", json.readTree("9223372036854775808"));
        ((ObjectNode) bad.get(6).get("attributes")).put("score", Double.NaN);
        ((ObjectNode) bad.get(7).get("attributes")).put("gen_ai.completion", "x".repeat(200_001));
        ((ObjectNode) bad.get(8).get("attributes")).put("app.route", "r".repeat(257));
        ObjectNode good = llm(T, "00f067aa0ba902b6", null, "r", "standin-pro", 0, 10, "a");
        bad.add(good);
        IngestResult r = collector(null).ingest(batch(bad.toArray(ObjectNode[]::new)), "c");
        assertThat(r.accepted()).isEqualTo(1);
        assertThat(r.rejected()).extracting(IngestResult.Rejected::index).containsExactly(0, 1, 2, 3, 4, 5, 6, 7, 8);
        assertThat(r.rejected().get(0).errors()).containsExactly(
                "span.attributes.gen_ai.completion holds a NUL character");
    }

    @Test
    void aSpanOverTheSizeOfAKafkaMessageIsRefusedOnItsOwn() {
        ObjectNode large = llm(T, "00f067aa0ba902b1", null, "r", "standin-pro", 0, 10, "a");
        ObjectNode attrs = (ObjectNode) large.get("attributes");
        for (int i = 0; i < 40; i++) {
            attrs.put("note." + i, "n".repeat(30_000));
        }
        ObjectNode good = llm(T, "00f067aa0ba902b2", null, "r", "standin-pro", 0, 10, "a");
        IngestResult r = collector("llmobs-java.spans.v1").ingest(batch(large, good), "c");
        assertThat(r.accepted()).isEqualTo(1);
        assertThat(r.rejected().getFirst().errors().getFirst()).contains("at most 900000 are stored");
    }

    @Test
    void theResponseModelsPriceCountsFirstAndDuplicatesCountNothing() {
        Collector c = collector(null);
        ObjectNode s = llm(T, "00f067aa0ba902b8", null, "r", "standin-pro", 0, 10, "a");
        ((ObjectNode) s.get("attributes")).put("gen_ai.response.model", "standin-lite");
        ObjectNode dated = llm(T, "00f067aa0ba902b9", null, "r", "standin-pro", 0, 10, "a");
        ((ObjectNode) dated.get("attributes")).put("gen_ai.response.model", "standin-pro-2026-12-01");
        ObjectNode unknown = llm(T, "00f067aa0ba902ba", null, "r", "mystery-model", 0, 10, "a");
        c.ingest(batch(s, dated, unknown), "c");
        c.ingest(batch(s, dated, unknown), "c");
        assertThat(store.span("00f067aa0ba902b8").orElseThrow().costUsd())
                .isEqualByComparingTo(PriceTable.load().cost("standin-lite", 1000, 200));
        assertThat(store.span("00f067aa0ba902b9").orElseThrow().costUsd()).isEqualByComparingTo("0.0045");
        assertThat(registry.find("llmobs.unpriced.spans").counters().stream().mapToDouble(x -> x.count()).sum())
                .isEqualTo(1);
    }
}
