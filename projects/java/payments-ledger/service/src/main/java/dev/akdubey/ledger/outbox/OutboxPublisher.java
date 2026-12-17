package dev.akdubey.ledger.outbox;

import java.util.List;

/**
 * Publishes a batch of outbox messages in order and reports the confirmed prefix.
 *
 * @author Animesh Kumar Dubey
 */
public interface OutboxPublisher {

    /** Ids confirmed in order; {@code failedId} is the first one that was not, with its error. */
    record Result(List<Long> publishedIds, Long failedId, String error) {

        public static Result all(List<OutboxMessage> batch) {
            return new Result(batch.stream().map(OutboxMessage::id).toList(), null, null);
        }
    }

    Result publish(List<OutboxMessage> batch);
}
