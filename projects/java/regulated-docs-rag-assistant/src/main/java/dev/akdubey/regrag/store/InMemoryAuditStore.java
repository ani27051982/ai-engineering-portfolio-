package dev.akdubey.regrag.store;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Offline audit trail, bounded so a long-running demo cannot grow without limit (oldest entries go first).
 *
 * @author Animesh Kumar Dubey
 */
public final class InMemoryAuditStore implements AuditStore {

    private final Map<String, AuditRecord> records;

    public InMemoryAuditStore(int limit) {
        this.records = new LinkedHashMap<>(256, 0.75f, false) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, AuditRecord> eldest) {
                return size() > limit;
            }
        };
    }

    @Override
    public synchronized void record(AuditRecord record, ObjectNode event) {
        records.put(record.requestId(), record);
    }

    @Override
    public synchronized Optional<AuditRecord> find(String requestId) {
        return Optional.ofNullable(records.get(requestId));
    }

    @Override
    public synchronized List<AuditRecord> recent(int limit) {
        List<AuditRecord> all = new ArrayList<>(records.values());
        Collections.reverse(all);
        return all.subList(0, Math.min(limit, all.size()));
    }

    @Override
    public String name() {
        return "in-memory";
    }
}
