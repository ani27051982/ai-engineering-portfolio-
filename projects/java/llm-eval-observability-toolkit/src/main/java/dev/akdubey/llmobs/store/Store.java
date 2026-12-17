package dev.akdubey.llmobs.store;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.List;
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

    List<StoredSpan> spansEndingIn(long fromExclusiveNanos, long toInclusiveNanos);

    Optional<Long> latestSpanEndNanos();

    long spanCount();

    /** Upserts on (span id, evaluator): a re-evaluated span replaces its verdict instead of adding one. */
    void saveEvalResults(List<EvalResult> results);

    List<EvalResult> evalResultsForTrace(String traceId);

    List<EvalResult> evalResultsEndingIn(long fromExclusiveNanos, long toInclusiveNanos);

    /** The pending or firing alert of a rule. */
    Optional<AlertRecord> openAlert(String rule);

    /** Inserts or updates an alert by id. */
    void saveAlert(AlertRecord alert);

    /** Removes a pending alert whose condition cleared before it fired (it was never published). */
    void deleteAlert(String alertId);

    /**
     * Saves the alert and records the transition (to firing or resolved) with its outbox message in one
     * transaction. Returns false when the transition was already recorded (another replica won).
     */
    boolean recordAlertTransition(AlertRecord alert, Instant at, OutboxMessage message);

    List<AlertRecord> alerts(String state, String rule, int limit);

    void saveOfflineRun(String runId, JsonNode report);

    Optional<JsonNode> offlineRun(String runId);

    /** All stored offline reports, newest first. */
    List<JsonNode> offlineRuns();

    /** Claims up to {@code limit} unpublished outbox messages in id order and passes them to {@code publisher}. */
    int relayOutbox(int limit, OutboxPublisher publisher);

    /**
     * Publishes a batch; the messages it returns are marked as published in the same transaction as the claim.
     * Throwing leaves every message unpublished for the next round.
     */
    @FunctionalInterface
    interface OutboxPublisher {
        List<OutboxMessage> publish(List<OutboxMessage> batch);
    }

    long outboxPending();

    /** True when the store answers (readiness). */
    boolean ping();
}
