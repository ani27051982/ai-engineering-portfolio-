package dev.akdubey.ledger.outbox;

import java.time.Instant;

/**
 * An event waiting in the outbox: written in the same transaction as the state change it describes, published
 * later by the relay. {@code key} is the Kafka record key (the payment id).
 *
 * @author Animesh Kumar Dubey
 */
public record OutboxMessage(long id, String eventId, String topic, String eventType, String key, String payload,
                            Instant createdAt) {
}
