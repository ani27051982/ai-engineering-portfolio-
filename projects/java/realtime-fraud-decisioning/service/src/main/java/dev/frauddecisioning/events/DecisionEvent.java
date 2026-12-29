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

    /** The same event for people who may see decisions but no account details. */
    public DecisionEvent withoutAccount() {
        Transaction masked = transaction == null ? null : new Transaction(transaction.transactionId(), null,
                transaction.amount(), transaction.currency(), transaction.merchantCategory(), transaction.country(),
                null, transaction.timestamp());
        return new DecisionEvent(sequence, type, recordedAt, transactionId, null, masked, decision, score, reasons,
                fallbackUsed, modelVersion);
    }

    public enum Type {
        DECISION,
        REVIEW_RESOLVED
    }
}
