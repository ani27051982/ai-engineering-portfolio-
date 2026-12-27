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

    /** A message to add; its outbox id is the position it gets. */
    record Entry(String eventId, String topic, String eventType, String key, String payload) {
    }

    /** Adds messages in this order; called inside the transaction that made the changes. */
    void append(List<Entry> entries);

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
