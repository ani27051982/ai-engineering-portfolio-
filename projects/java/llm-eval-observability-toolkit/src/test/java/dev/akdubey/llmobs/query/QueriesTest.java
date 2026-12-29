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
import dev.akdubey.llmobs.sdk.SpanData;
import dev.akdubey.llmobs.store.EvalResult;
import dev.akdubey.llmobs.store.InMemoryStore;
import dev.akdubey.llmobs.store.Store;
import dev.akdubey.llmobs.store.StoredSpan;
import dev.akdubey.llmobs.store.TraceFilter;
import dev.akdubey.llmobs.support.TestSpans;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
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
    private final MetricsSummary metrics = new MetricsSummary(store,
            Clock.fixed(T0.plus(Duration.ofHours(1)), ZoneOffset.UTC));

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
                "llm_judge", Map.of("total", 1L, "passed", 0L, "pass_rate", 0.0),
                "refusal", Map.of("total", 1L, "passed", 1L, "pass_rate", 1.0)));

        Map<String, Object> fiveMin = metrics.summary("5m", "route", T0.plusSeconds(30));
        assertThat((List<?>) fiveMin.get("groups")).hasSize(1);
        Map<String, Object> latest = metrics.summary("1d", "route", null);
        assertThat(latest.get("end")).isEqualTo("2026-12-01T10:01:00.300Z");
        assertThatThrownBy(() -> metrics.summary("2h", "model", null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> metrics.summary("1h", "app", null)).isInstanceOf(IllegalArgumentException.class);
    }

    private static StoredSpan stored(String trace, int n, String parent, long startMs, long durationMs, String app,
                                     Instant base) {
        long start = TestSpans.nanos(base) + startMs * 1_000_000L;
        SpanData d = new SpanData(trace, TestSpans.hex(n, 16), parent, "s" + n, "llm", start,
                start + durationMs * 1_000_000L, "OK", null, Map.of(), null, null, null);
        return new StoredSpan(d, app, "support.answer", "standin-pro", null, base);
    }

    @Test
    void aClientWithAWrongClockDoesNotMoveTheDefaultWindow() {
        store.insertSpans(List.of(stored("f".repeat(32), 1, null, 0, 1000, "support-bot",
                Instant.parse("2126-01-01T00:00:00Z"))), Store.OutboxFactory.NONE);
        assertThat(metrics.summary("1h", "route", null).get("end")).isEqualTo("2026-12-01T10:01:00.300Z");
        // Nothing but spans from the future: the window ends now.
        InMemoryStore future = new InMemoryStore();
        future.insertSpans(List.of(stored("f".repeat(32), 1, null, 0, 1000, "support-bot",
                Instant.parse("2126-01-01T00:00:00Z"))), Store.OutboxFactory.NONE);
        assertThat(new MetricsSummary(future, Clock.fixed(T0, ZoneOffset.UTC)).summary("1h", "route", null).get("end"))
                .isEqualTo("2026-12-01T10:00:00.000Z");
    }

    @Test
    void offlineRunsStayOutOfTheSummary() {
        Map<String, Object> before = metrics.summary("1h", "route", null);
        store.insertSpans(List.of(stored("e".repeat(32), 2, null, 120_000, 1000, "offline-eval", T0)),
                Store.OutboxFactory.NONE);
        assertThat(metrics.summary("1h", "route", null)).isEqualTo(before);
    }

    @Test
    @SuppressWarnings("unchecked")
    void aCycleOfParentsStillGivesEverySpanOnce() {
        String cycle = "c".repeat(32);
        store.insertSpans(List.of(stored(cycle, 11, TestSpans.hex(12, 16), 5, 10, "x", T0),
                stored(cycle, 12, TestSpans.hex(11, 16), 1, 10, "x", T0),
                stored(cycle, 13, TestSpans.hex(11, 16), 9, 10, "x", T0)), Store.OutboxFactory.NONE);
        assertThat(traces.list(TraceFilter.none(), null)).extracting(m -> m.get("trace_id")).contains(cycle, A, B);
        List<Map<String, Object>> spans = (List<Map<String, Object>>) traces.trace(cycle).orElseThrow().get("spans");
        assertThat(spans).extracting(s -> s.get("span_id")).containsExactly(TestSpans.hex(12, 16),
                TestSpans.hex(11, 16), TestSpans.hex(13, 16));
        assertThat(spans).extracting(s -> s.get("depth")).containsExactly(0, 1, 2);
    }

    @Test
    void aTraceStartsWithItsEarliestSpanEvenIfThatIsNotTheRoot() {
        String skewed = "d".repeat(32);
        store.insertSpans(List.of(stored(skewed, 21, null, 50, 100, "x", T0),
                stored(skewed, 22, TestSpans.hex(21, 16), 20, 10, "x", T0)), Store.OutboxFactory.NONE);
        Object start = traces.trace(skewed).orElseThrow().get("start_time");
        assertThat(traces.list(TraceFilter.none(), null)).filteredOn(m -> skewed.equals(m.get("trace_id")))
                .extracting(m -> m.get("start_time")).containsExactly(start);
    }

    @Test
    void anEmptyRouteIsNoRoute() {
        store.insertSpans(List.of(stored("e".repeat(32), 31, null, 0, 1, "x", T0.plusSeconds(90_000))),
                Store.OutboxFactory.NONE);
        StoredSpan s = store.trace("e".repeat(32)).getFirst();
        store.insertSpans(List.of(new StoredSpan(new SpanData("f".repeat(32), TestSpans.hex(32, 16), null, "chat", "llm",
                s.startNanos(), s.endNanos(), "OK", null, Map.of(), null, null, null), "", "", "", null, T0)),
                Store.OutboxFactory.NONE);
        for (String by : List.of("route", "model")) {
            assertThat((List<Map<String, Object>>) metrics.summary("5m", by, T0.plusSeconds(90_060)).get("groups"))
                    .extracting(g -> g.get("key")).contains("(none)").doesNotContain("");
        }
    }

    @Test
    void aVeryDeepTraceDoesNotOverflowTheStack() {
        String deep = "d".repeat(32);
        List<StoredSpan> chain = new ArrayList<>();
        for (int i = 1; i <= 50_000; i++) {
            chain.add(stored(deep, i, i == 1 ? null : TestSpans.hex(i - 1, 16), i, 1, "x", T0));
        }
        store.insertSpans(chain, Store.OutboxFactory.NONE);
        assertThat((List<?>) traces.trace(deep).orElseThrow().get("spans")).hasSize(50_000);
    }

    @Test
    void nearestRankPercentiles() {
        List<Double> xs = java.util.stream.IntStream.rangeClosed(1, 20).mapToObj(i -> (double) i).toList();
        assertThat(MetricsSummary.percentiles(xs)).isEqualTo(Map.of("p50", 10.0, "p95", 19.0, "p99", 20.0));
        Map<String, Object> empty = MetricsSummary.percentiles(List.of());
        assertThat(empty.get("p95")).isNull();
    }
}
