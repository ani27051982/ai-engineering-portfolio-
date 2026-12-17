package dev.akdubey.llmobs.query;

import static dev.akdubey.llmobs.support.TestSpans.T0;
import static dev.akdubey.llmobs.support.TestSpans.batch;
import static dev.akdubey.llmobs.support.TestSpans.error;
import static dev.akdubey.llmobs.support.TestSpans.llm;
import static dev.akdubey.llmobs.support.TestSpans.span;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.config.PriceTable;
import dev.akdubey.llmobs.ingest.Collector;
import dev.akdubey.llmobs.ingest.LlmobsMetrics;
import dev.akdubey.llmobs.ingest.SpanValidator;
import dev.akdubey.llmobs.store.EvalResult;
import dev.akdubey.llmobs.store.InMemoryStore;
import dev.akdubey.llmobs.store.TraceFilter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Trace listing and filters, the span tree with offsets, evaluator results per span and the metrics summary.
 *
 * @author Animesh Kumar Dubey
 */
class QueriesTest {

    private static final String A = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    private static final String B = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    private final InMemoryStore store = new InMemoryStore();
    private final TraceQueries traces = new TraceQueries(store);
    private final MetricsSummary metrics = new MetricsSummary(store);

    @BeforeEach
    void seed() {
        Collector c = new Collector(store, new SpanValidator(), PriceTable.load(),
                new LlmobsMetrics(new SimpleMeterRegistry()), new ObjectMapper(), Clock.fixed(T0, ZoneOffset.UTC), null);
        c.ingest(batch(
                span(A, "a000000000000001", null, "agent support-bot", "agent", 0, 2000),
                span(A, "a000000000000002", "a000000000000001", "retrieve", "retrieval", 10, 90),
                llm(A, "a000000000000003", "a000000000000001", "support.answer", "standin-pro", 100, 1800, "Hi"),
                span(A, "a000000000000004", "a000000000000003", "lookup_order", "tool", 150, 20)), "c1");
        c.ingest(batch(error(llm(B, "b000000000000001", null, "extract.invoice", "standin-lite", 60_000, 300, null),
                "timeout")), "c2");
        store.saveEvalResults(List.of(
                new EvalResult("a000000000000003", A, "refusal", true, null, "ok", "support-bot", "support.answer",
                        "standin-pro", store.span("a000000000000003").orElseThrow().endNanos(), T0),
                new EvalResult("a000000000000003", A, "llm_judge", false, 2.0, "weak", "support-bot",
                        "support.answer", "standin-pro", store.span("a000000000000003").orElseThrow().endNanos(), T0)));
    }

    @Test
    void listsNewestFirstAndFilters() {
        List<Map<String, Object>> all = traces.list(TraceFilter.none(), null);
        assertThat(all).extracting(m -> m.get("trace_id")).containsExactly(B, A);
        Map<String, Object> a = all.get(1);
        assertThat(a.get("span_count")).isEqualTo(4);
        assertThat(a.get("duration_ms")).isEqualTo(2000.0);
        assertThat(a.get("status")).isEqualTo("OK");
        assertThat(a.get("cost_usd")).isEqualTo(0.0045);
        assertThat(traces.list(new TraceFilter(null, null, null, "ERROR", null), 10)).hasSize(1);
        assertThat(traces.list(new TraceFilter("support.answer", null, null, null, null), 10)).hasSize(1);
        assertThat(traces.list(new TraceFilter(null, null, "standin-lite", null, null), 10)).hasSize(1);
        assertThat(traces.list(new TraceFilter(null, null, null, null, 1000.0), 10)).hasSize(1);
        assertThat(traces.list(TraceFilter.none(), 1)).hasSize(1);
    }

    @Test
    void traceDetailIsADepthFirstTreeWithOffsetsAndEvals() {
        Map<String, Object> t = traces.trace(A).orElseThrow();
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> spans = (List<Map<String, Object>>) t.get("spans");
        assertThat(spans).extracting(s -> s.get("span_id")).containsExactly("a000000000000001", "a000000000000002",
                "a000000000000003", "a000000000000004");
        assertThat(spans).extracting(s -> s.get("depth")).containsExactly(0, 1, 1, 2);
        assertThat(spans).extracting(s -> s.get("offset_ms")).containsExactly(0.0, 10.0, 100.0, 150.0);
        Map<String, Object> llm = spans.get(2);
        assertThat(llm.get("input_tokens")).isEqualTo(1000L);
        assertThat(spans.get(0).get("input_tokens")).isNull();
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> evals = (List<Map<String, Object>>) llm.get("evals");
        assertThat(evals).extracting(e -> e.get("evaluator")).containsExactly("llm_judge", "refusal");
        assertThat(t.get("start_time")).isEqualTo("2026-12-01T10:00:00.000Z");
        assertThat(traces.trace("cccccccccccccccccccccccccccccccc")).isEmpty();
    }

    @Test
    void metricsSummaryGroupsByModelAndRoute() {
        Map<String, Object> byModel = metrics.summary("1h", "model", T0.plus(Duration.ofMinutes(5)));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> groups = (List<Map<String, Object>>) byModel.get("groups");
        assertThat(groups).extracting(g -> g.get("key")).containsExactly("standin-lite", "standin-pro");
        Map<String, Object> lite = groups.get(0);
        assertThat(lite.get("requests")).isEqualTo(1);
        assertThat(lite.get("error_rate")).isEqualTo(1.0);
        assertThat(lite.get("cost_usd")).isEqualTo(0.0);
        Map<String, Object> pro = groups.get(1);
        assertThat(pro.get("latency_ms")).isEqualTo(Map.of("p50", 1800.0, "p95", 1800.0, "p99", 1800.0));
        assertThat(pro.get("cost_usd")).isEqualTo(0.0045);
        assertThat(pro.get("evals")).isEqualTo(Map.of(
                "llm_judge", Map.of("total", 1, "passed", 0, "pass_rate", 0.0),
                "refusal", Map.of("total", 1, "passed", 1, "pass_rate", 1.0)));

        Map<String, Object> fiveMin = metrics.summary("5m", "route", T0.plusSeconds(30));
        assertThat((List<?>) fiveMin.get("groups")).hasSize(1);
        Map<String, Object> latest = metrics.summary("1d", "route", null);
        assertThat(latest.get("end")).isEqualTo("2026-12-01T10:01:00.300Z");
        assertThatThrownBy(() -> metrics.summary("2h", "model", null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> metrics.summary("1h", "app", null)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void nearestRankPercentiles() {
        List<Double> xs = java.util.stream.IntStream.rangeClosed(1, 20).mapToObj(i -> (double) i).toList();
        assertThat(MetricsSummary.percentiles(xs)).isEqualTo(Map.of("p50", 10.0, "p95", 19.0, "p99", 20.0));
        Map<String, Object> empty = MetricsSummary.percentiles(List.of());
        assertThat(empty.get("p95")).isNull();
    }
}
