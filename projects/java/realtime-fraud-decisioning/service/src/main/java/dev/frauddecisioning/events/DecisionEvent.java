package dev.frauddecisioning.events;

import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.decision.Transaction;
import java.time.Instant;
import java.util.List;

/**
 * One entry of the decision event stream: the in-memory event log by default, the outbox table with Postgres.
 *
 * @param sequence    position in the stream (log index in memory, outbox id in Postgres)
 * @param accountId   the account; also the Kafka partition key, so one account's events stay in order
 * @param transaction the full transaction for DECISION events (what replay needs); null for REVIEW_RESOLVED
 *
 * @author Animesh Kumar Dubey
 */
public record DecisionEvent(
        long sequence,
        Type type,
        Instant recordedAt,
        String transactionId,
        String accountId,
        Transaction transaction,
        Decision decision,
        Double score,
        List<String> reasons,
        boolean fallbackUsed,
        String modelVersion) {

    public enum Type {
        DECISION,
        REVIEW_RESOLVED
    }
}
