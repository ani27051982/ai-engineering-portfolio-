package dev.frauddecisioning.events;

/**
 * Receives a copy of every event appended to the in-memory log, synchronously. Implementations must not throw
 * or block. Kafka publishing does not use this hook: it goes through the outbox relay instead.
 */
public interface DecisionEventSink {

    void publish(DecisionEvent event);
}
