package dev.akdubey.llmobs.query;

import dev.akdubey.llmobs.config.Durations;
import dev.akdubey.llmobs.sdk.TimeSource;
import dev.akdubey.llmobs.store.EvalCount;
import dev.akdubey.llmobs.store.Num;
import dev.akdubey.llmobs.store.SpanSelector;
import dev.akdubey.llmobs.store.Store;
import dev.akdubey.llmobs.store.StoredSpan;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;

/**
 * {@code GET /v1/metrics/summary}: per model or per route over a window (5m, 1h or 1d) ending at {@code end}:
 * requests (llm spans), errors and error rate, nearest-rank p50/p95/p99 latency, tokens, cost (priced spans
 * only, with the count of unpriced requests next to it) and the pass rate of each evaluator. The window is
 * {@code (end - window, end]} over span end times; evaluator results count by the end time of the span they
 * evaluated. {@code end} defaults to the end of the newest stored span, so a finished demo day can be browsed; a span
 * from a machine whose clock is more than {@link #CLOCK_SKEW} ahead does not move it. Spans of offline runs sent to
 * the collector are not live traffic and are left out.
 *
 * @author Animesh Kumar Dubey
 */
public final class MetricsSummary {

    public static final Set<String> WINDOWS = Set.of("5m", "1h", "1d");
    public static final Set<String> GROUP_BY = Set.of("model", "route");
    /** How far in the future a span may end and still count as the newest one. */
    static final Duration CLOCK_SKEW = Duration.ofMinutes(10);
    static final String NONE = "(none)";

    private final Store store;
    private final Clock clock;

    public MetricsSummary(Store store, Clock clock) {
        this.store = store;
        this.clock = clock;
    }

    public Map<String, Object> summary(String window, String groupBy, Instant end) {
        if (!WINDOWS.contains(window)) {
            throw new IllegalArgumentException("window must be one of 5m, 1h, 1d");
        }
        if (!GROUP_BY.contains(groupBy)) {
            throw new IllegalArgumentException("group_by must be model or route");
        }
        Duration w = Durations.parse(window);
        Instant now = clock.instant();
        long endNanos = end != null ? TimeSource.toNanos(end)
                : store.latestSpanEndNanos(TimeSource.toNanos(now.plus(CLOCK_SKEW))).orElse(TimeSource.toNanos(now));
        long startNanos = endNanos - w.toNanos();
        Function<String, String> key = v -> v == null || v.isEmpty() ? NONE : v;

        Map<String, List<StoredSpan>> groups = new TreeMap<>();
        for (StoredSpan s : store.llmSpansEndingIn(startNanos, endNanos, SpanSelector.LIVE)) {
            groups.computeIfAbsent(key.apply("model".equals(groupBy) ? s.model() : s.route()),
                    k -> new ArrayList<>()).add(s);
        }
        Map<String, Map<String, long[]>> evals = new TreeMap<>();
        for (EvalCount r : store.evalCountsEndingIn(startNanos, endNanos, SpanSelector.LIVE)) {
            String k = key.apply("model".equals(groupBy) ? r.model() : r.route());
            long[] c = evals.computeIfAbsent(k, x -> new TreeMap<>()).computeIfAbsent(r.evaluator(), x -> new long[2]);
            c[0] += r.total();
            c[1] += r.passed();
            groups.computeIfAbsent(k, x -> new ArrayList<>());
        }
        List<Map<String, Object>> out = new ArrayList<>();
        groups.forEach((k, spans) -> out.add(group(k, spans, evals.getOrDefault(k, Map.of()))));

        Map<String, Object> m = new LinkedHashMap<>();
        m.put("window", window);
        m.put("group_by", groupBy);
        m.put("start", Num.iso(TimeSource.toInstant(startNanos)));
        m.put("end", Num.iso(TimeSource.toInstant(endNanos)));
        m.put("groups", out);
        return m;
    }

    static Map<String, Object> group(String key, List<StoredSpan> spans, Map<String, long[]> evals) {
        long errors = spans.stream().filter(StoredSpan::isError).count();
        List<Double> latencies = spans.stream().map(StoredSpan::durationMs).sorted().toList();
        BigDecimal cost = BigDecimal.ZERO;
        long unpriced = 0;
        long in = 0;
        long out = 0;
        for (StoredSpan s : spans) {
            in += s.inputTokens();
            out += s.outputTokens();
            if (s.costUsd() == null) {
                unpriced++;
            } else {
                cost = cost.add(s.costUsd());
            }
        }
        Map<String, Object> g = new LinkedHashMap<>();
        g.put("key", key);
        g.put("requests", spans.size());
        g.put("errors", errors);
        g.put("error_rate", spans.isEmpty() ? null : Num.rate(errors, spans.size()));
        g.put("latency_ms", percentiles(latencies));
        g.put("input_tokens", in);
        g.put("output_tokens", out);
        // Null only when none of the group's llm spans is priced (docs/contract.md, Clarifications).
        g.put("cost_usd", unpriced == spans.size() ? null : Num.money(cost));
        g.put("unpriced_requests", unpriced);
        Map<String, Object> e = new LinkedHashMap<>();
        evals.forEach((name, c) -> {
            Map<String, Object> x = new LinkedHashMap<>();
            x.put("total", c[0]);
            x.put("passed", c[1]);
            x.put("pass_rate", Num.rate(c[1], c[0]));
            e.put(name, x);
        });
        g.put("evals", e);
        return g;
    }

    public static Map<String, Object> percentiles(List<Double> sortedAscending) {
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("p50", Num.percentile(sortedAscending, 50));
        p.put("p95", Num.percentile(sortedAscending, 95));
        p.put("p99", Num.percentile(sortedAscending, 99));
        return p;
    }
}
