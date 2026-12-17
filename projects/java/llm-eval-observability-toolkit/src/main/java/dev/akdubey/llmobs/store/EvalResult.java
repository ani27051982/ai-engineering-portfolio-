package dev.akdubey.llmobs.store;

import dev.akdubey.llmobs.sdk.TimeSource;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * One evaluator verdict for one span ({@code schemas/eval.result.v1.schema.json}). Unique on
 * (span id, evaluator), so a redelivered span cannot count twice. {@code spanEndNanos} places the verdict in time:
 * metrics and alert windows attribute a result to the end time of the span it evaluated.
 *
 * @author Animesh Kumar Dubey
 */
public record EvalResult(String spanId, String traceId, String evaluator, boolean passed, Double score,
                         String reason, String app, String route, String model, long spanEndNanos,
                         Instant evaluatedAt) {

    public Map<String, Object> toJson() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("span_id", spanId);
        m.put("trace_id", traceId);
        m.put("evaluator", evaluator);
        m.put("passed", passed);
        m.put("score", score);
        m.put("reason", reason);
        m.put("app", app);
        m.put("route", route);
        m.put("model", model);
        m.put("span_end_time", Num.iso(TimeSource.toInstant(spanEndNanos)));
        m.put("evaluated_at", Num.iso(evaluatedAt));
        return m;
    }
}
