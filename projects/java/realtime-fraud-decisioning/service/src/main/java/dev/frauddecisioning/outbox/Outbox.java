package dev.frauddecisioning.outbox;

import java.time.Duration;

/** Events recorded with their decisions and not yet confirmed as published to Kafka.
 *
 * @author Animesh Kumar Dubey
 */
public interface Outbox {

    /**
     * Hands up to {@code limit} unpublished messages, oldest first, to {@code publisher} and marks the ones it
     * confirms as published. Implementations make sure only one relay publishes at a time, which keeps the
     * per-account order of the outbox on the Kafka partitions.
     *
     * @return how many messages were published
     */
    int relayBatch(int limit, OutboxPublisher publisher);

    long pendingCount();

    /** Deletes published messages older than {@code olderThan}; returns how many. */
    int purgePublished(Duration olderThan);
}
