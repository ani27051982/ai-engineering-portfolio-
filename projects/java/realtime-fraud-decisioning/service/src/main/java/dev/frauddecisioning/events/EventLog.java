package dev.frauddecisioning.events;

import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.decision.Transaction;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * Append only, in-memory event log. It is the source of truth that feature state can be rebuilt
 * from; external sinks (Kafka) receive a copy of each event but are not read back here.
 */
public class EventLog {

    private final List<DecisionEvent> events = new ArrayList<>();
    private final Clock clock;
    private final List<DecisionEventSink> sinks;

    public EventLog(Clock clock, List<DecisionEventSink> sinks) {
        this.clock = clock;
        this.sinks = List.copyOf(sinks);
    }

    public DecisionEvent appendDecision(Transaction tx, Decision decision, Double score, List<String> reasons,
                                        boolean fallbackUsed, String modelVersion) {
        return append(seq -> new DecisionEvent(seq, DecisionEvent.Type.DECISION, clock.instant(),
                tx.transactionId(), tx, decision, score, reasons, fallbackUsed, modelVersion));
    }

    public DecisionEvent appendReviewResolved(String transactionId, Decision outcome) {
        return append(seq -> new DecisionEvent(seq, DecisionEvent.Type.REVIEW_RESOLVED, clock.instant(),
                transactionId, null, outcome, null, List.of(), false, null));
    }

    private DecisionEvent append(java.util.function.LongFunction<DecisionEvent> factory) {
        DecisionEvent event;
        synchronized (events) {
            event = factory.apply(events.size() + 1L);
            events.add(event);
        }
        for (DecisionEventSink sink : sinks) {
            sink.publish(event);
        }
        return event;
    }

    /** Events in append order, as a copy. */
    public List<DecisionEvent> all() {
        synchronized (events) {
            return List.copyOf(events);
        }
    }

    public List<DecisionEvent> tail(int limit) {
        synchronized (events) {
            int from = Math.max(0, events.size() - limit);
            return List.copyOf(events.subList(from, events.size()));
        }
    }

    public void forEach(Consumer<DecisionEvent> consumer) {
        all().forEach(consumer);
    }

    public int size() {
        synchronized (events) {
            return events.size();
        }
    }
}
