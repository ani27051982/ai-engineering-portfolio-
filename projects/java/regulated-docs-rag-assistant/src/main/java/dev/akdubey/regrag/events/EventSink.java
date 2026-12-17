package dev.akdubey.regrag.events;

import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * What happens to an answer event after its audit row is stored. Three wirings:
 *
 * <ul>
 *   <li>no Kafka: statistics are updated directly (in the audit transaction with Postgres, see
 *       {@code JdbcAuditStore}; here for the in-memory store);</li>
 *   <li>Kafka and Postgres: nothing here, the outbox relay publishes the row the audit transaction wrote;</li>
 *   <li>Kafka without Postgres: published straight away by an idempotent producer (no durable outbox, so an event
 *       can be lost if the process dies first; the README says so).</li>
 * </ul>
 *
 * @author Animesh Kumar Dubey
 */
@FunctionalInterface
public interface EventSink {

    void afterAudit(String requestId, ObjectNode event);

    EventSink NONE = (id, e) -> {
    };
}
