package dev.frauddecisioning.events;

import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.decision.Transaction;
import java.time.Instant;
import java.util.List;

/**
 * One entry of the append only event log.
 *
 * @param transaction the full transaction for DECISION events (what replay needs); null for REVIEW_RESOLVED
 */
public record DecisionEvent(
        long sequence,
        Type type,
        Instant recordedAt,
        String transactionId,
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
