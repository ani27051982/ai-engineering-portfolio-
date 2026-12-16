package dev.frauddecisioning.events;

/**
 * Receives a copy of every event appended to the log. Implementations must not throw.
 */
public interface DecisionEventSink {

    void publish(DecisionEvent event);
}
