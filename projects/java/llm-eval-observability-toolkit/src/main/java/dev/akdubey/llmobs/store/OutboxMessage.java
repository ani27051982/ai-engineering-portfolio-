package dev.akdubey.llmobs.store;

import java.time.Instant;
import java.util.Map;

/**
 * A Kafka record waiting in the transactional outbox. It is written in the same transaction as the rows it
 * describes, and the relay publishes it afterwards, so an event is published if and only if its data is stored.
 * {@code id} is assigned by the store (0 before insert).
 *
 * @author Animesh Kumar Dubey
 */
public record OutboxMessage(long id, String topic, String key, String payload, Map<String, String> headers,
                            Instant createdAt) {

    public OutboxMessage {
        headers = headers == null ? Map.of() : Map.copyOf(headers);
    }
}
