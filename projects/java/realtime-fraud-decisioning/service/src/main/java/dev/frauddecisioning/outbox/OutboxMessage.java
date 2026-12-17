package dev.frauddecisioning.outbox;

import dev.frauddecisioning.events.DecisionEvent;
import dev.frauddecisioning.messaging.MessageCodec;

/**
 * One event waiting in the outbox.
 *
 * @param id            outbox position (Postgres identity, or the in-memory log sequence); relay order
 * @param eventId       deterministic event id (also a Kafka header), what consumers deduplicate on
 * @param eventType     DECISION or REVIEW_RESOLVED
 * @param transactionId correlation id carried as a Kafka header
 * @param key           Kafka record key: the account id
 * @param payload       the JSON message, already validated against schemas/fraud.decisions.v1.schema.json
 *
 * @author Animesh Kumar Dubey
 */
public record OutboxMessage(long id, String eventId, String eventType, String transactionId, String key,
                            String payload) {

    public static OutboxMessage of(long id, DecisionEvent event, MessageCodec codec) {
        return new OutboxMessage(id, MessageCodec.eventId(event.type(), event.transactionId()).toString(),
                event.type().name(), event.transactionId(), event.accountId(), codec.encodeDecisionEvent(event));
    }
}
