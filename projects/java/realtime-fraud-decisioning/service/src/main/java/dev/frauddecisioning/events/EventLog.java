package dev.frauddecisioning.events;

import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.decision.Transaction;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * Append only, in-memory event log: the default store when no database is configured. Feature state can be
 * rebuilt from it, and with the {@code kafka} profile (and no Postgres) it doubles as the outbox that the
 * relay publishes from. Sinks receive a copy of each event synchronously and must not throw or block.
 *
 * @author Animesh Kumar Dubey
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
                tx.transactionId(), tx.accountId(), tx, decision, score, reasons, fallbackUsed, modelVersion));
    }

    public DecisionEvent appendReviewResolved(String transactionId, String accountId, Decision outcome) {
        return append(seq -> new DecisionEvent(seq, DecisionEvent.Type.REVIEW_RESOLVED, clock.instant(),
                transactionId, accountId, null, outcome, null, List.of(), false, null));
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

    /** Up to {@code limit} events starting at zero based index {@code from}, as a copy. */
    public List<DecisionEvent> slice(int from, int limit) {
        synchronized (events) {
            int start = Math.min(Math.max(0, from), events.size());
            int end = Math.min(events.size(), start + Math.max(0, limit));
            return List.copyOf(events.subList(start, end));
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
