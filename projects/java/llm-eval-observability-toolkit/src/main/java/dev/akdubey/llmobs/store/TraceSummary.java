package dev.akdubey.llmobs.store;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * A trace as one row of {@code GET /v1/traces}, computed from its spans the same way for every store: the root is
 * the span without a parent (the earliest one when there are several), the trace starts with its earliest span, the
 * duration is the root's (or latest end minus earliest start without a root), the status is ERROR when any span
 * failed, and the cost sums the priced spans (null when none is priced).
 *
 * @author Animesh Kumar Dubey
 */
public record TraceSummary(String traceId, String rootSpanId, String name, String kind, String app, String route,
                           String status, long startNanos, double durationMs, int spanCount, BigDecimal costUsd,
                           List<String> models) {

    public static TraceSummary of(List<StoredSpan> spans) {
        if (spans.isEmpty()) {
            throw new IllegalArgumentException("a trace has at least one span");
        }
        Comparator<StoredSpan> byStart = Comparator.comparingLong(StoredSpan::startNanos)
                .thenComparing(StoredSpan::spanId);
        StoredSpan root = spans.stream().filter(s -> s.span().parentSpanId() == null).min(byStart).orElse(null);
        long start = spans.stream().mapToLong(StoredSpan::startNanos).min().orElseThrow();
        long end = spans.stream().mapToLong(StoredSpan::endNanos).max().orElseThrow();
        double duration = root == null ? Num.nanosToMs(end - start) : root.durationMs();
        // Without a root: the earliest span whose parent is not stored, or the earliest of a cycle.
        Set<String> ids = spans.stream().map(StoredSpan::spanId).collect(Collectors.toSet());
        StoredSpan first = root != null ? root
                : spans.stream().filter(s -> !ids.contains(s.span().parentSpanId())).min(byStart)
                        .orElseGet(() -> spans.stream().min(byStart).orElseThrow());
        boolean error = spans.stream().anyMatch(StoredSpan::isError);
        BigDecimal cost = null;
        TreeSet<String> models = new TreeSet<>();
        String app = first.app();
        String route = first.route();
        for (StoredSpan s : spans) {
            if (s.costUsd() != null) {
                cost = cost == null ? s.costUsd() : cost.add(s.costUsd());
            }
            if (s.model() != null) {
                models.add(s.model());
            }
            if (app == null) {
                app = s.app();
            }
            if (route == null && s.route() != null) {
                route = s.route();
            }
        }
        return new TraceSummary(first.traceId(), root == null ? null : root.spanId(), first.span().name(),
                first.span().kind(), app, route, error ? "ERROR" : "OK", start, duration, spans.size(),
                Num.cost(cost), new ArrayList<>(models));
    }

    public boolean matches(TraceFilter f, List<StoredSpan> spans) {
        if (f.status() != null && !f.status().equalsIgnoreCase(status)) {
            return false;
        }
        if (f.minLatencyMs() != null && durationMs < f.minLatencyMs()) {
            return false;
        }
        if (f.route() != null && spans.stream().noneMatch(s -> f.route().equals(s.route()))) {
            return false;
        }
        if (f.app() != null && spans.stream().noneMatch(s -> f.app().equals(s.app()))) {
            return false;
        }
        return f.model() == null || spans.stream().anyMatch(s -> f.model().equals(s.model()));
    }

    public Map<String, Object> toJson() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("trace_id", traceId);
        m.put("root_span_id", rootSpanId);
        m.put("name", name);
        m.put("kind", kind);
        m.put("app", app);
        m.put("route", route);
        m.put("status", status);
        m.put("start_time", Num.iso(dev.akdubey.llmobs.sdk.TimeSource.toInstant(startNanos)));
        m.put("duration_ms", durationMs);
        m.put("span_count", spanCount);
        m.put("cost_usd", Num.money(costUsd));
        m.put("models", models);
        return m;
    }
}
