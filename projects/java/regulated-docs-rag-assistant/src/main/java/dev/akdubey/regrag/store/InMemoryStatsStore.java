package dev.akdubey.regrag.store;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Offline statistics, fed directly by the ask path (no Kafka) or by the Kafka consumer without Postgres.
 *
 * @author Animesh Kumar Dubey
 */
public final class InMemoryStatsStore implements StatsStore {

    /** The last ids are enough to recognise a redelivery, and a long run cannot grow without limit. */
    static final int REMEMBERED_EVENTS = 100_000;

    private final Set<String> seen = Collections.newSetFromMap(new LinkedHashMap<>() {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
            return size() > REMEMBERED_EVENTS;
        }
    });
    private final Map<String, long[]> docs = new TreeMap<>();
    private final Map<String, Long> refusals = new TreeMap<>();

    @Override
    public synchronized boolean apply(String eventId, JsonNode event) {
        if (!seen.add(eventId)) {
            return false;
        }
        StatsStore.deltas(event).forEach((key, d) -> {
            long[] row = docs.computeIfAbsent(key, k -> new long[4]);
            for (int i = 0; i < 4; i++) {
                row[i] += d[i];
            }
        });
        if (event.path("refused").asBoolean()) {
            refusals.merge(event.path("refusal_reason").asText(), 1L, Long::sum);
        }
        return true;
    }

    @Override
    public synchronized List<DocStat> docStats() {
        List<DocStat> out = new ArrayList<>();
        docs.forEach((key, r) -> {
            int colon = key.lastIndexOf(':');
            out.add(new DocStat(key.substring(0, colon), key.substring(colon + 1), r[0], r[1], r[2], r[3]));
        });
        return out;
    }

    @Override
    public synchronized Map<String, Long> refusalStats() {
        return Map.copyOf(refusals);
    }
}
