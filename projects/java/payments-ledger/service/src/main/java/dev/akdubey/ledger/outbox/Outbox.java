package dev.akdubey.ledger.outbox;

import java.time.Duration;
import java.util.List;
import java.util.function.Function;

/**
 * The relay's view of the outbox.
 *
 * @author Animesh Kumar Dubey
 */
public interface Outbox {

    /** Adds a message; called inside the transaction that made the change. */
    void append(String eventId, String topic, String eventType, String key, String payload);

    /**
     * Hands up to {@code limit} unpublished messages, oldest first, to {@code publish} and marks the ones it
     * confirmed. The Postgres implementation holds an advisory lock while doing so, so only one relay publishes at a
     * time and order is kept across replicas.
     *
     * @return how many were marked published
     */
    int relayBatch(int limit, Function<List<OutboxMessage>, OutboxPublisher.Result> publish);

    long pendingCount();

    /** Deletes published messages older than {@code retention}. */
    int purgePublished(Duration retention);
}
