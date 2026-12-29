package dev.akdubey.llmobs.store;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The offline default store: everything in memory, guarded by one lock, indexed by trace and by span end time so
 * metric and alert windows are range lookups. Lost on restart, which is fine for local runs, tests and the demo.
 *
 * @author Animesh Kumar Dubey
 */
public final class InMemoryStore implements Store {

    private final Map<String, StoredSpan> spans = new HashMap<>();
    private final Map<String, List<StoredSpan>> byTrace = new HashMap<>();
    private final NavigableMap<Long, List<StoredSpan>> byEnd = new TreeMap<>();
    private final Map<String, EvalResult> evals = new LinkedHashMap<>();
    private final NavigableMap<Long, List<EvalResult>> evalsByEnd = new TreeMap<>();
    private final Map<String, AlertRecord> alerts = new LinkedHashMap<>();
    private final Set<String> alertTransitions = new HashSet<>();
    private final Map<String, JsonNode> offlineRuns = new LinkedHashMap<>();
    private final List<OutboxMessage> outbox = new ArrayList<>();
    private final ReentrantLock relayLock = new ReentrantLock();
    private long outboxSeq;

    @Override
    public synchronized List<StoredSpan> insertSpans(List<StoredSpan> batch, OutboxFactory factory) {
        List<StoredSpan> inserted = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (StoredSpan s : batch) {
            if (!spans.containsKey(s.spanId()) && seen.add(s.spanId())) {
                inserted.add(s);
            }
        }
        List<OutboxMessage> messages = factory.messages(inserted);
        for (StoredSpan s : inserted) {
            spans.put(s.spanId(), s);
            byTrace.computeIfAbsent(s.traceId(), k -> new ArrayList<>()).add(s);
            byEnd.computeIfAbsent(s.endNanos(), k -> new ArrayList<>()).add(s);
        }
        messages.forEach(this::appendOutbox);
        return inserted;
    }

    private void appendOutbox(OutboxMessage m) {
        outbox.add(new OutboxMessage(++outboxSeq, m.topic(), m.key(), m.payload(), m.headers(), m.createdAt()));
    }

    @Override
    public synchronized Optional<StoredSpan> span(String spanId) {
        return Optional.ofNullable(spans.get(spanId));
    }

    @Override
    public synchronized List<StoredSpan> trace(String traceId) {
        return List.copyOf(byTrace.getOrDefault(traceId, List.of()));
    }

    @Override
    public synchronized List<TraceSummary> traces(TraceFilter filter, int limit) {
        List<TraceSummary> out = new ArrayList<>();
        for (List<StoredSpan> t : byTrace.values()) {
            TraceSummary s = TraceSummary.of(t);
            if (s.matches(filter, t)) {
                out.add(s);
            }
        }
        out.sort(Comparator.comparingLong(TraceSummary::startNanos).thenComparing(TraceSummary::traceId).reversed());
        return out.size() > limit ? List.copyOf(out.subList(0, limit)) : out;
    }

    @Override
    public synchronized List<StoredSpan> llmSpansEndingIn(long fromExclusive, long toInclusive, SpanSelector sel) {
        List<StoredSpan> out = new ArrayList<>();
        for (List<StoredSpan> ended : window(byEnd, fromExclusive, toInclusive)) {
            for (StoredSpan s : ended) {
                if (s.isLlm() && sel.matches(s.app(), s.route(), s.model())) {
                    out.add(s);
                }
            }
        }
        return out;
    }

    @Override
    public synchronized BigDecimal costEndingIn(long fromExclusive, long toInclusive, SpanSelector sel) {
        BigDecimal total = BigDecimal.ZERO;
        for (List<StoredSpan> ended : window(byEnd, fromExclusive, toInclusive)) {
            for (StoredSpan s : ended) {
                if (s.costUsd() != null && sel.matches(s.app(), s.route(), s.model())) {
                    total = total.add(s.costUsd());
                }
            }
        }
        return total;
    }

    /** The values of a half-open window; empty when it ends before it starts. */
    private static <T> Collection<T> window(NavigableMap<Long, T> byEnd, long fromExclusive, long toInclusive) {
        return fromExclusive >= toInclusive ? List.of()
                : byEnd.subMap(fromExclusive, false, toInclusive, true).values();
    }

    @Override
    public synchronized Optional<Long> latestSpanEndNanos(long notAfter) {
        for (Map.Entry<Long, List<StoredSpan>> e : byEnd.headMap(notAfter, true).descendingMap().entrySet()) {
            if (e.getValue().stream().anyMatch(s -> SpanSelector.LIVE.matches(s.app(), s.route(), s.model()))) {
                return Optional.of(e.getKey());
            }
        }
        return Optional.empty();
    }

    @Override
    public synchronized long spanCount() {
        return spans.size();
    }

    @Override
    public synchronized List<EvalResult> saveEvalResults(List<EvalResult> results) {
        List<EvalResult> stored = new ArrayList<>();
        for (EvalResult r : results) {
            if (evals.putIfAbsent(r.spanId() + "|" + r.evaluator(), r) == null) {
                evalsByEnd.computeIfAbsent(r.spanEndNanos(), k -> new ArrayList<>()).add(r);
                stored.add(r);
            }
        }
        return stored;
    }

    @Override
    public synchronized List<EvalResult> evalResultsForTrace(String traceId) {
        return evals.values().stream().filter(r -> r.traceId().equals(traceId)).toList();
    }

    @Override
    public synchronized List<EvalCount> evalCountsEndingIn(long fromExclusive, long toInclusive, SpanSelector sel) {
        Map<List<String>, long[]> counts = new LinkedHashMap<>();
        for (List<EvalResult> ended : window(evalsByEnd, fromExclusive, toInclusive)) {
            for (EvalResult r : ended) {
                if (sel.matches(r.app(), r.route(), r.model())) {
                    long[] c = counts.computeIfAbsent(Arrays.asList(r.evaluator(), r.app(), r.route(), r.model()),
                            k -> new long[2]);
                    c[0]++;
                    c[1] += r.passed() ? 1 : 0;
                }
            }
        }
        List<EvalCount> out = new ArrayList<>();
        counts.forEach((k, c) -> out.add(new EvalCount(k.get(0), k.get(1), k.get(2), k.get(3), c[0], c[1])));
        return out;
    }

    @Override
    public synchronized Optional<AlertRecord> openAlert(String rule) {
        return alerts.values().stream().filter(a -> a.rule().equals(rule) && a.open()).findFirst();
    }

    @Override
    public synchronized void updateAlertValue(AlertRecord alert) {
        AlertRecord stored = alerts.get(alert.alertId());
        if (stored != null && stored.state().equals(alert.state())) {
            alerts.put(alert.alertId(), stored.with(stored.state(), alert.value(), stored.firedAt(),
                    stored.resolvedAt(), alert.lastEvaluatedAt()));
        }
    }

    @Override
    public synchronized boolean deletePendingAlert(String alertId) {
        AlertRecord stored = alerts.get(alertId);
        return stored != null && "pending".equals(stored.state()) && alerts.remove(alertId) != null;
    }

    @Override
    public synchronized boolean transitionAlert(String fromState, AlertRecord alert, Instant at,
                                                OutboxMessage message) {
        AlertRecord stored = alerts.get(alert.alertId());
        boolean unchanged = fromState == null ? stored == null && openAlert(alert.rule()).isEmpty()
                : stored != null && stored.state().equals(fromState);
        if (!unchanged) {
            return false;
        }
        alerts.put(alert.alertId(), alert);
        if (!"pending".equals(alert.state()) && alertTransitions.add(alert.alertId() + "|" + alert.state())
                && message != null) {
            appendOutbox(message);
        }
        return true;
    }

    @Override
    public synchronized List<AlertRecord> alerts(String state, String rule, int limit) {
        return alerts.values().stream()
                .filter(a -> state == null || a.state().equals(state))
                .filter(a -> rule == null || a.rule().equals(rule))
                .sorted(Comparator.comparing(AlertRecord::startedAt).reversed().thenComparing(AlertRecord::rule))
                .limit(limit).toList();
    }

    @Override
    public synchronized void saveOfflineRun(String runId, JsonNode report) {
        offlineRuns.remove(runId);
        offlineRuns.put(runId, report.deepCopy());
    }

    @Override
    public synchronized Optional<JsonNode> offlineRun(String runId) {
        return Optional.ofNullable(offlineRuns.get(runId));
    }

    @Override
    public synchronized List<JsonNode> offlineRuns() {
        List<JsonNode> out = new ArrayList<>(offlineRuns.values());
        java.util.Collections.reverse(out);
        return out;
    }

    @Override
    public int relayOutbox(int limit, OutboxPublisher publisher) {
        List<OutboxMessage> batch;
        relayLock.lock();
        try {
            synchronized (this) {
                batch = List.copyOf(outbox.subList(0, Math.min(outbox.size(), limit)));
            }
            if (batch.isEmpty()) {
                return 0;
            }
            Relayed result = publisher.publish(batch);
            Set<Long> settled = new HashSet<>();
            result.published().forEach(m -> settled.add(m.id()));
            result.failed().keySet().forEach(m -> settled.add(m.id()));
            synchronized (this) {
                // Settled messages are not kept: nothing in memory reads them again.
                outbox.subList(0, batch.size()).removeIf(m -> settled.contains(m.id()));
            }
            return settled.size();
        } finally {
            relayLock.unlock();
        }
    }

    /** Nothing to do: settled messages leave the list at once. */
    @Override
    public int purgeOutbox(Instant before) {
        return 0;
    }

    @Override
    public synchronized long outboxPending() {
        return outbox.size();
    }

    @Override
    public boolean ping() {
        return true;
    }
}
