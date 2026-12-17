package dev.akdubey.llmobs.offline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.llmobs.cli.LocalToolkit;
import dev.akdubey.llmobs.config.GateThresholds;
import dev.akdubey.llmobs.sdk.InMemorySpanExporter;
import dev.akdubey.llmobs.sdk.SpanData;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The offline runner (deterministic, traced) and the regression gate's checks.
 *
 * @author Animesh Kumar Dubey
 */
class OfflineTest {

    private static final Instant CREATED = Instant.parse("2026-12-01T00:00:00Z");
    private final ObjectMapper json = new ObjectMapper();
    private final LocalToolkit kit = LocalToolkit.create(Clock.systemUTC());
    private final List<DatasetItem> items = DatasetItem.load(DatasetItem.DEFAULT_DATASET);

    private ObjectNode run(String variant) {
        return kit.offlineRunner().run(DatasetItem.DEFAULT_DATASET, items, variant, CREATED, null);
    }

    @Test
    void runsAreDeterministicAndSummarised() {
        ObjectNode a = run("lite");
        ObjectNode b = run("lite");
        assertThat(a).isEqualTo(b);
        JsonNode s = a.path("summary");
        assertThat(s.path("items").asInt()).isEqualTo(48);
        assertThat(a.path("items")).hasSize(48);
        assertThat(s.path("pass_rate").asDouble()).isEqualTo(0.9375);
        assertThat(s.path("evaluators").path("json_schema").path("pass_rate").asDouble()).isEqualTo(0.8125);
        assertThat(a.path("variant").asText()).isEqualTo("lite");
        assertThat(a.path("dataset").asText()).isEqualTo("offline_eval.jsonl");
    }

    @Test
    void runsAreTracedWithOneTracePerItem() {
        InMemorySpanExporter exporter = new InMemorySpanExporter();
        kit.offlineRunner().run(DatasetItem.DEFAULT_DATASET, items.subList(0, 4), "pro", CREATED, exporter);
        List<SpanData> spans = exporter.spans();
        assertThat(spans).hasSize(4);
        assertThat(spans).allSatisfy(sp -> {
            assertThat(sp.kind()).isEqualTo("llm");
            assertThat(sp.parentSpanId()).isNull();
            assertThat(sp.name()).isEqualTo("chat standin-pro");
            assertThat(sp.attribute("app.name")).isEqualTo("offline-eval");
            assertThat(sp.attribute("llmobs.run_id")).isEqualTo("offline-pro");
            assertThat(sp.attribute("llmobs.variant")).isEqualTo("pro");
        });
        assertThat(spans.getFirst().startTimeUnixNano()).isEqualTo(CREATED.getEpochSecond() * 1_000_000_000L);
        assertThat(spans.get(1).startTimeUnixNano()).isEqualTo(spans.get(0).endTimeUnixNano());
    }

    @Test
    void unknownVariantIsBadInput() {
        assertThatThrownBy(() -> run("nope")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void gatePassesTheGoodCandidateAndFailsTheBadOne() {
        Gate gate = new Gate(GateThresholds.load());
        ObjectNode pro = run("pro");
        Map<String, Object> good = gate.compare(pro, run("lite-v2"));
        assertThat(good.get("passed")).isEqualTo(true);
        Map<String, Object> bad = gate.compare(pro, run("lite"));
        assertThat(bad.get("passed")).isEqualTo(false);
        assertThat(bad.get("failures")).isEqualTo(List.of("pass_rate", "evaluator:json_schema"));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> checks = (List<Map<String, Object>>) bad.get("checks");
        assertThat(checks).extracting(c -> c.get("name")).doesNotContain("evaluator:latency_slo")
                .contains("cost_usd", "latency_p95_ms");
    }

    @Test
    void gateChecksLimitsAndRejectsBadInput() throws Exception {
        Gate gate = new Gate(new GateThresholds(0.02, 0.05, 0.10, 0.20));
        JsonNode base = report("d", 0.90, 0.010, 1000, Map.of("refusal", 1.0, "latency_slo", 1.0));
        assertThat(gate.compare(base, report("d", 0.88, 0.011, 1200, Map.of("refusal", 0.95, "latency_slo", 0.1)))
                .get("passed")).isEqualTo(true);
        Map<String, Object> v = gate.compare(base, report("d", 0.87, 0.0111, 1201, Map.of("refusal", 0.94)));
        assertThat(v.get("failures")).isEqualTo(List.of("pass_rate", "evaluator:refusal", "cost_usd",
                "latency_p95_ms"));
        assertThat(gate.compare(base, report("d", 0.9, 0.01, 1000, Map.of())).get("failures"))
                .isEqualTo(List.of("evaluator:refusal"));
        assertThatThrownBy(() -> gate.compare(base, report("other", 0.9, 0.01, 1000, Map.of())))
                .isInstanceOf(Gate.BadInputException.class);
        assertThatThrownBy(() -> gate.compare(base, json.readTree("{\"run_id\":\"x\"}")))
                .isInstanceOf(Gate.BadInputException.class);
    }

    private JsonNode report(String dataset, double passRate, double cost, double p95, Map<String, Double> evals) {
        ObjectNode r = json.createObjectNode();
        r.put("run_id", "r-" + passRate);
        r.put("dataset", dataset);
        ObjectNode s = r.putObject("summary");
        s.put("pass_rate", passRate);
        s.put("cost_usd", cost);
        s.putObject("latency_ms").put("p95", p95);
        ObjectNode e = s.putObject("evaluators");
        evals.forEach((k, v) -> e.putObject(k).put("pass_rate", v));
        return r;
    }
}
