package dev.akdubey.llmgateway.audit;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Keeps the most recent audit entries in a bounded ring buffer and writes each
 * one as a JSON line to the {@code AUDIT} logger, ready for a log shipper.
 * This is the read side by default; with Postgres the admin API reads the
 * {@code audit_records} table instead (filled by the usage pipeline).
 *
 * @author Animesh Kumar Dubey
 */
@Component
public class AuditLog implements AuditReader {

    private static final Logger auditLogger = LoggerFactory.getLogger("AUDIT");
    private static final int CAPACITY = 1_000;

    private final ObjectMapper objectMapper;
    private final Deque<AuditEntry> entries = new ArrayDeque<>();

    public AuditLog(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public void record(AuditEntry entry) {
        synchronized (entries) {
            if (entries.size() == CAPACITY) {
                entries.removeFirst();
            }
            entries.addLast(entry);
        }
        try {
            auditLogger.info(objectMapper.writeValueAsString(entry));
        } catch (JsonProcessingException e) {
            auditLogger.warn("could not serialise audit entry {}", entry.requestId());
        }
    }

    /** Most recent first, optionally filtered by tenant. */
    @Override
    public List<AuditEntry> recent(String tenantId, int limit) {
        List<AuditEntry> result = new ArrayList<>();
        synchronized (entries) {
            var it = entries.descendingIterator();
            while (it.hasNext() && result.size() < limit) {
                AuditEntry e = it.next();
                if (tenantId == null || tenantId.equals(e.tenantId())) {
                    result.add(e);
                }
            }
        }
        return result;
    }
}
