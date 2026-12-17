package dev.akdubey.regrag.store;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Optional;

/**
 * The audit trail. {@link #record} stores the audit row and, when the deployment publishes events through the
 * transactional outbox, the event in the same transaction.
 *
 * @author Animesh Kumar Dubey
 */
public interface AuditStore {

    void record(AuditRecord record, ObjectNode event);

    Optional<AuditRecord> find(String requestId);

    List<AuditRecord> recent(int limit);

    String name();
}
