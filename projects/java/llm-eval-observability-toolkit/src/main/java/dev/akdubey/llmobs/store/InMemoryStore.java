package dev.akdubey.llmobs.store;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.ArrayList;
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
    private long outboxSeq;
    private int outboxPublished;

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
        out.sort(Comparator.comparingLong(TraceSummary::startNanos).reversed().thenComparing(TraceSummary::traceId));
        return out.size() > limit ? List.copyOf(out.subList(0, limit)) : out;
    }

    @Override
    public synchronized List<StoredSpan> spansEndingIn(long fromExclusive, long toInclusive) {
        List<StoredSpan> out = new ArrayList<>();
        byEnd.subMap(fromExclusive, false, toInclusive, true).values().forEach(out::addAll);
        return out;
    }

    @Override
    public synchronized Optional<Long> latestSpanEndNanos() {
        return byEnd.isEmpty() ? Optional.empty() : Optional.of(byEnd.lastKey());
    }

    @Override
    public synchronized long spanCount() {
        return spans.size();
    }

    @Override
    public synchronized void saveEvalResults(List<EvalResult> results) {
        for (EvalResult r : results) {
            EvalResult old = evals.put(r.spanId() + "|" + r.evaluator(), r);
            if (old != null) {
                evalsByEnd.get(old.spanEndNanos()).remove(old);
            }
            evalsByEnd.computeIfAbsent(r.spanEndNanos(), k -> new ArrayList<>()).add(r);
        }
    }

    @Override
    public synchronized List<EvalResult> evalResultsForTrace(String traceId) {
        return evals.values().stream().filter(r -> r.traceId().equals(traceId)).toList();
    }

    @Override
    public synchronized List<EvalResult> evalResultsEndingIn(long fromExclusive, long toInclusive) {
        List<EvalResult> out = new ArrayList<>();
        evalsByEnd.subMap(fromExclusive, false, toInclusive, true).values().forEach(out::addAll);
        return out;
    }

    @Override
    public synchronized Optional<AlertRecord> openAlert(String rule) {
        return alerts.values().stream().filter(a -> a.rule().equals(rule) && a.open()).findFirst();
    }

    @Override
    public synchronized void saveAlert(AlertRecord alert) {
        alerts.put(alert.alertId(), alert);
    }

    @Override
    public synchronized void deleteAlert(String alertId) {
        alerts.remove(alertId);
    }

    @Override
    public synchronized boolean recordAlertTransition(AlertRecord alert, Instant at, OutboxMessage message) {
        if (!alertTransitions.add(alert.alertId() + "|" + alert.state())) {
            return false;
        }
        alerts.put(alert.alertId(), alert);
        if (message != null) {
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
        synchronized (this) {
            batch = List.copyOf(outbox.subList(outboxPublished, Math.min(outbox.size(), outboxPublished + limit)));
        }
        if (batch.isEmpty()) {
            return 0;
        }
        List<OutboxMessage> done = publisher.publish(batch);
        synchronized (this) {
            // Messages are published in order, so the published ones are a prefix of the batch.
            int n = 0;
            while (n < batch.size() && n < done.size() && batch.get(n).id() == done.get(n).id()) {
                n++;
            }
            outboxPublished += n;
            return n;
        }
    }

    @Override
    public synchronized long outboxPending() {
        return outbox.size() - outboxPublished;
    }

    @Override
    public boolean ping() {
        return true;
    }
}
