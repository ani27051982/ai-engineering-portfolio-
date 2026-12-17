package dev.frauddecisioning.messaging;

import dev.frauddecisioning.decision.Decision;
import java.time.Instant;
import java.util.List;

/**
 * The review notifier's view of a review case, built only from fraud.decisions events: what a case-management
 * tool or an analyst inbox would show. OPEN on a REVIEW decision, CLOSED on its REVIEW_RESOLVED event.
 *
 * @author Animesh Kumar Dubey
 */
public record CaseNotification(
        String transactionId,
        String accountId,
        Status status,
        Double score,
        List<String> reasons,
        Instant openedAt,
        Decision outcome,
        Instant closedAt) {

    public enum Status {
        OPEN,
        CLOSED
    }
}
