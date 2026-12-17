package dev.akdubey.regrag.store;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.Map;

/**
 * Per-document answer statistics built from answer events: how often each document version was retrieved, cited,
 * part of an answer or of a refusal, and refusals by reason. {@link #apply} is idempotent by event id, so a
 * redelivered Kafka record is counted once.
 *
 * @author Animesh Kumar Dubey
 */
public interface StatsStore {

    /** One row per document version. */
    record DocStat(String docId, String version, long retrieved, long cited, long answered, long refused) {
    }

    /** @return false when the event was already applied */
    boolean apply(String eventId, JsonNode event);

    List<DocStat> docStats();

    Map<String, Long> refusalStats();

    /** The per-document deltas an event implies; shared by both implementations so they count alike. */
    static Map<String, long[]> deltas(JsonNode event) {
        Map<String, long[]> out = new java.util.TreeMap<>();
        boolean refused = event.path("refused").asBoolean();
        for (JsonNode r : event.path("retrieved")) {
            long[] d = out.computeIfAbsent(r.path("doc_id").asText() + ":" + r.path("version").asText(),
                    k -> new long[4]);
            d[0] = 1;
            d[refused ? 3 : 2] = 1;
        }
        for (JsonNode c : event.path("cited")) {
            out.computeIfAbsent(c.path("doc_id").asText() + ":" + c.path("version").asText(), k -> new long[4])[1] = 1;
        }
        return out;
    }
}
