package dev.akdubey.llmobs.store;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * One alert: a breach of one rule from the moment it went pending until it resolved. {@code state} is
 * {@code pending}, {@code firing} or {@code resolved}; a rule has at most one pending or firing alert at a time.
 *
 * @author Animesh Kumar Dubey
 */
public record AlertRecord(String alertId, String rule, String type, String fingerprint, String severity, String state,
                          Double value, double threshold, Map<String, String> labels, Instant startedAt,
                          Instant firedAt, Instant resolvedAt, Instant lastEvaluatedAt, String summary) {

    public AlertRecord {
        labels = labels == null ? Map.of() : Map.copyOf(labels);
    }

    public AlertRecord with(String newState, Double newValue, Instant fired, Instant resolved, Instant evaluated) {
        return new AlertRecord(alertId, rule, type, fingerprint, severity, newState, newValue, threshold, labels,
                startedAt, fired, resolved, evaluated, summary);
    }

    public boolean open() {
        return "pending".equals(state) || "firing".equals(state);
    }

    public Map<String, Object> toJson() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("alert_id", alertId);
        m.put("rule", rule);
        m.put("type", type);
        m.put("fingerprint", fingerprint);
        m.put("severity", severity);
        m.put("state", state);
        m.put("value", value);
        m.put("threshold", threshold);
        m.put("labels", new LinkedHashMap<>(labels));
        m.put("started_at", Num.iso(startedAt));
        m.put("fired_at", Num.iso(firedAt));
        m.put("resolved_at", Num.iso(resolvedAt));
        m.put("last_evaluated_at", Num.iso(lastEvaluatedAt));
        m.put("summary", summary);
        return m;
    }
}
