package dev.akdubey.llmobs.store;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The system of record: spans, evaluator results, alerts, offline run reports and the transactional outbox.
 * {@link InMemoryStore} is the offline default; {@link JdbcStore} keeps everything in Postgres. Both give the same
 * answers, which the API tests and the Postgres integration test check.
 *
 * <p>Time windows are half-open over span end times, {@code (fromExclusive, toInclusive]}, in Unix nanoseconds.
 *
 * @author Animesh Kumar Dubey
 */
public interface Store {

    /**
     * Stores the spans whose span id is new and returns them; spans already stored are skipped (idempotent
     * ingest). The outbox messages produced by {@code outbox} for the new spans are written in the same
     * transaction.
     */
    List<StoredSpan> insertSpans(List<StoredSpan> spans, OutboxFactory outbox);

    /** Builds the outbox messages for newly stored spans (empty when Kafka is off). */
    @FunctionalInterface
    interface OutboxFactory {
        List<OutboxMessage> messages(List<StoredSpan> inserted);

        OutboxFactory NONE = inserted -> List.of();
    }

    Optional<StoredSpan> span(String spanId);

    List<StoredSpan> trace(String traceId);

    /** Newest traces first (by trace start), filtered. */
    List<TraceSummary> traces(TraceFilter filter, int limit);

    /**
     * The llm spans of a window, for metrics and latency or error rules. They carry what a window needs (app,
     * route, model, status, times, tokens and cost), not the texts: the prompt, completion, documents and other
     * attributes may be missing, so a busy day does not have to fit into memory.
     */
    List<StoredSpan> llmSpansEndingIn(long fromExclusiveNanos, long toInclusiveNanos, SpanSelector selector);

    /** Sum of the priced spans' cost in a window; zero when there is none. */
    BigDecimal costEndingIn(long fromExclusiveNanos, long toInclusiveNanos, SpanSelector selector);

    /** End time of the newest live span that ended at or before {@code notAfterNanos}. */
    Optional<Long> latestSpanEndNanos(long notAfterNanos);

    long spanCount();

    /** Stores the verdicts that (span id, evaluator) does not have yet and returns those; the first verdict stays. */
    List<EvalResult> saveEvalResults(List<EvalResult> results);

    List<EvalResult> evalResultsForTrace(String traceId);

    /** Verdict counts per evaluator, app, route and model over the spans of a window. */
    List<EvalCount> evalCountsEndingIn(long fromExclusiveNanos, long toInclusiveNanos, SpanSelector selector);

    /** The pending or firing alert of a rule. */
    Optional<AlertRecord> openAlert(String rule);

    /** Stores the running value of an alert, only while it is still in {@code alert.state()}. */
    void updateAlertValue(AlertRecord alert);

    /** Removes a pending alert whose condition cleared before it fired. Returns false when it is not pending. */
    boolean deletePendingAlert(String alertId);

    /**
     * Compare and set: moves the rule's alert from {@code fromState} (null: no open alert) to {@code alert}, only
     * if the stored state is still the one the caller read. A move to firing or resolved writes its outbox message
     * in the same transaction, once per (alert id, state). Returns false, and changes nothing, when another replica
     * was faster.
     */
    boolean transitionAlert(String fromState, AlertRecord alert, Instant at, OutboxMessage message);

    List<AlertRecord> alerts(String state, String rule, int limit);

    void saveOfflineRun(String runId, JsonNode report);

    Optional<JsonNode> offlineRun(String runId);

    /** All stored offline reports, newest first. */
    List<JsonNode> offlineRuns();

    /**
     * Claims up to {@code limit} unpublished outbox messages in id order and passes them to {@code publisher}. One
     * relay at a time, so messages reach the broker in the order they were written. Returns how many were settled
     * (published or marked as failed); 0 also when another replica is relaying.
     */
    int relayOutbox(int limit, OutboxPublisher publisher);

    /**
     * Publishes a batch; what it returns is recorded in the same transaction as the claim. Throwing leaves every
     * message unpublished for the next round.
     */
    @FunctionalInterface
    interface OutboxPublisher {
        Relayed publish(List<OutboxMessage> batch);
    }

    /**
     * The outcome of a relay round: the messages the broker acknowledged, and those it can never accept (too large)
     * with the reason. Everything else stays in the outbox.
     */
    record Relayed(List<OutboxMessage> published, Map<OutboxMessage, String> failed) {
        public static Relayed published(List<OutboxMessage> messages) {
            return new Relayed(messages, Map.of());
        }
    }

    /** Deletes published and failed outbox messages created before {@code before}; returns how many. */
    int purgeOutbox(Instant before);

    long outboxPending();

    /** True when the store answers (readiness). */
    boolean ping();
}
