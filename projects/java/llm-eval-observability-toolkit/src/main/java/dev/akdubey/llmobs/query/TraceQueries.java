package dev.akdubey.llmobs.query;

import dev.akdubey.llmobs.sdk.Attr;
import dev.akdubey.llmobs.sdk.SpanData;
import dev.akdubey.llmobs.sdk.TimeSource;
import dev.akdubey.llmobs.store.EvalResult;
import dev.akdubey.llmobs.store.Num;
import dev.akdubey.llmobs.store.Store;
import dev.akdubey.llmobs.store.StoredSpan;
import dev.akdubey.llmobs.store.TraceFilter;
import dev.akdubey.llmobs.store.TraceSummary;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/**
 * {@code GET /v1/traces} and {@code GET /v1/traces/{trace_id}}. A trace comes back as a span tree flattened
 * depth-first (children by start time), each span with its depth and offset from the trace start, so the UI can
 * draw a waterfall without rebuilding the tree. Spans whose parent is not in the trace are treated as roots. Parents
 * come from clients, so a trace may hold a cycle or a very deep chain: every span is listed exactly once, and the
 * earliest span no root leads to starts a further tree.
 *
 * @author Animesh Kumar Dubey
 */
public final class TraceQueries {

    public static final int DEFAULT_LIMIT = 50;
    public static final int MAX_LIMIT = 500;

    private final Store store;

    public TraceQueries(Store store) {
        this.store = store;
    }

    public List<Map<String, Object>> list(TraceFilter filter, Integer limit) {
        int n = limit == null ? DEFAULT_LIMIT : Math.max(1, Math.min(MAX_LIMIT, limit));
        return store.traces(filter, n).stream().map(TraceSummary::toJson).toList();
    }

    public Optional<Map<String, Object>> trace(String traceId) {
        List<StoredSpan> spans = store.trace(traceId);
        if (spans.isEmpty()) {
            return Optional.empty();
        }
        TraceSummary summary = TraceSummary.of(spans);
        long traceStart = summary.startNanos();
        Map<String, List<Map<String, Object>>> evalsBySpan = new HashMap<>();
        for (EvalResult r : store.evalResultsForTrace(traceId)) {
            evalsBySpan.computeIfAbsent(r.spanId(), k -> new ArrayList<>()).add(r.toJson());
        }
        evalsBySpan.values().forEach(l -> l.sort(Comparator.comparing(m -> (String) m.get("evaluator"))));

        Set<String> ids = new HashSet<>();
        spans.forEach(s -> ids.add(s.spanId()));
        Map<String, List<StoredSpan>> children = new HashMap<>();
        List<StoredSpan> roots = new ArrayList<>();
        Comparator<StoredSpan> byStart = Comparator.comparingLong(StoredSpan::startNanos)
                .thenComparing(StoredSpan::spanId);
        for (StoredSpan s : spans) {
            String parent = s.span().parentSpanId();
            if (parent == null || !ids.contains(parent)) {
                roots.add(s);
            } else {
                children.computeIfAbsent(parent, k -> new ArrayList<>()).add(s);
            }
        }
        roots.sort(byStart);
        children.values().forEach(l -> l.sort(byStart));
        List<Map<String, Object>> out = new ArrayList<>();
        Set<String> visited = new HashSet<>();
        for (StoredSpan root : roots) {
            walk(root, traceStart, children, evalsBySpan, visited, out);
        }
        if (visited.size() < spans.size()) {
            for (StoredSpan s : spans.stream().sorted(byStart).toList()) {
                if (!visited.contains(s.spanId())) {
                    walk(s, traceStart, children, evalsBySpan, visited, out);
                }
            }
        }
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("trace_id", traceId);
        m.put("start_time", Num.iso(TimeSource.toInstant(traceStart)));
        m.put("duration_ms", summary.durationMs());
        m.put("status", summary.status());
        m.put("cost_usd", Num.money(summary.costUsd()));
        m.put("spans", out);
        return Optional.of(m);
    }

    private record Visit(StoredSpan span, int depth) {
    }

    /** Depth first with an explicit stack: the depth of a trace is the client's choice, not the thread's. */
    private static void walk(StoredSpan root, long traceStart, Map<String, List<StoredSpan>> children,
                             Map<String, List<Map<String, Object>>> evals, Set<String> visited,
                             List<Map<String, Object>> out) {
        Deque<Visit> stack = new ArrayDeque<>();
        stack.push(new Visit(root, 0));
        while (!stack.isEmpty()) {
            Visit v = stack.pop();
            String id = v.span().spanId();
            if (!visited.add(id)) {
                continue;
            }
            out.add(spanJson(v.span(), v.depth(), traceStart, evals.getOrDefault(id, List.of())));
            for (StoredSpan c : children.getOrDefault(id, List.of()).reversed()) {
                stack.push(new Visit(c, v.depth() + 1));
            }
        }
    }

    static Map<String, Object> spanJson(StoredSpan s, int depth, long traceStart, List<Map<String, Object>> evals) {
        SpanData d = s.span();
        Map<String, Object> attrs = new TreeMap<>(d.attributes());
        if (d.prompt() != null) {
            attrs.put(Attr.GEN_AI_PROMPT, d.prompt());
        }
        if (d.completion() != null) {
            attrs.put(Attr.GEN_AI_COMPLETION, d.completion());
        }
        if (d.retrievedContext() != null) {
            attrs.put(Attr.RETRIEVAL_DOCUMENTS, d.retrievedContext());
        }
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("span_id", d.spanId());
        m.put("parent_span_id", d.parentSpanId());
        m.put("name", d.name());
        m.put("kind", d.kind());
        m.put("depth", depth);
        m.put("offset_ms", Num.nanosToMs(d.startTimeUnixNano() - traceStart));
        m.put("start_time", Num.iso(TimeSource.toInstant(d.startTimeUnixNano())));
        m.put("end_time", Num.iso(TimeSource.toInstant(d.endTimeUnixNano())));
        m.put("duration_ms", s.durationMs());
        m.put("status", d.status());
        m.put("status_message", d.statusMessage());
        m.put("app", s.app());
        m.put("route", s.route());
        m.put("model", s.model());
        m.put("input_tokens", d.attributes().containsKey(Attr.GEN_AI_INPUT_TOKENS) ? s.inputTokens() : null);
        m.put("output_tokens", d.attributes().containsKey(Attr.GEN_AI_OUTPUT_TOKENS) ? s.outputTokens() : null);
        m.put("cost_usd", Num.money(s.costUsd()));
        m.put("attributes", attrs);
        m.put("evals", evals);
        return m;
    }
}
