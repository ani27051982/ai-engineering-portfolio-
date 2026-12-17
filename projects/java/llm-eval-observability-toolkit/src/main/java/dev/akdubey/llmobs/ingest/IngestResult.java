package dev.akdubey.llmobs.ingest;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The answer of {@code POST /v1/traces}: how many spans were stored, how many were already stored, and the
 * rejected spans with their reasons.
 *
 * @author Animesh Kumar Dubey
 */
public record IngestResult(int accepted, int duplicates, List<Rejected> rejected) {

    /** A rejected span: its index in the batch, its span id when it had one, and why. */
    public record Rejected(int index, String spanId, List<String> errors) {
    }

    public Map<String, Object> toJson() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("accepted", accepted);
        m.put("duplicates", duplicates);
        m.put("rejected", rejected.stream().map(r -> {
            Map<String, Object> x = new LinkedHashMap<>();
            x.put("index", r.index());
            x.put("span_id", r.spanId());
            x.put("errors", r.errors());
            return x;
        }).toList());
        return m;
    }
}
