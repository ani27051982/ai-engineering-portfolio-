package dev.frauddecisioning.messaging;

import java.util.List;
import java.util.Optional;

/**
 * Projection written by the {@code fraud-review-notifier} consumer group. Every apply is idempotent on the
 * event id, so a redelivered event (after a rebalance or a crash before the offset commit) changes nothing.
 *
 * @author Animesh Kumar Dubey
 */
public interface CaseNotifications {

    /** Longest list {@link #list} returns. */
    int LIST_LIMIT = 1_000;

    enum Result {
        /** Opened or closed a case. */
        APPLIED,
        /** This consumer group already processed the event id. */
        DUPLICATE,
        /** Not a review event (APPROVE or DECLINE decision); recorded as processed, nothing to notify. */
        IGNORED
    }

    Result apply(DecisionEventMessage event, String consumerGroup);

    /**
     * At most {@link #LIST_LIMIT} cases: open cases oldest first, closed cases with the last closed first, and without
     * a status the newest cases first.
     */
    List<CaseNotification> list(Optional<CaseNotification.Status> status);

    Optional<CaseNotification> find(String transactionId);
}
