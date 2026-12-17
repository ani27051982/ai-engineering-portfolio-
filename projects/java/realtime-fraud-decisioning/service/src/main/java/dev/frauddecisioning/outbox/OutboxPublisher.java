package dev.frauddecisioning.outbox;

import java.util.List;

/** Publishes a batch of outbox messages in order and reports how far it got.
 *
 * @author Animesh Kumar Dubey
 */
public interface OutboxPublisher {

    /**
     * @param publishedIds the ids confirmed by the broker, a prefix of the batch in order
     * @param failedId     the first message that failed, or null when the whole batch was confirmed
     * @param error        what went wrong with {@code failedId}
     */
    record Result(List<Long> publishedIds, Long failedId, String error) {

        public static Result all(List<OutboxMessage> batch) {
            return new Result(batch.stream().map(OutboxMessage::id).toList(), null, null);
        }
    }

    Result publish(List<OutboxMessage> batch);
}
