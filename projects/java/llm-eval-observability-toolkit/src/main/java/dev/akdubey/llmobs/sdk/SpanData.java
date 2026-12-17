package dev.akdubey.llmobs.sdk;

import java.util.List;
import java.util.Map;

/**
 * A finished span as it is exported: ids, timing, status, attributes and the (already redacted) prompt,
 * completion and retrieved documents. Immutable. On the wire the three text fields are the attributes
 * {@code gen_ai.prompt}, {@code gen_ai.completion} and {@code llmobs.retrieval.documents} (see {@link SpanWire}).
 * {@code retrievedContext} is null when the span did no retrieval and empty when retrieval found nothing; the
 * evaluators treat the two differently.
 *
 * @param kind one of {@code llm}, {@code agent}, {@code tool}, {@code retrieval}, {@code chain}
 * @param status {@code OK}, {@code ERROR} or {@code UNSET}
 * @author Animesh Kumar Dubey
 */
public record SpanData(String traceId, String spanId, String parentSpanId, String name, String kind,
                       long startTimeUnixNano, long endTimeUnixNano, String status, String statusMessage,
                       Map<String, Object> attributes, String prompt, String completion,
                       List<String> retrievedContext) {

    public SpanData {
        attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
        retrievedContext = retrievedContext == null ? null : List.copyOf(retrievedContext);
    }

    public double durationMs() {
        return (endTimeUnixNano - startTimeUnixNano) / 1_000_000.0;
    }

    public boolean isError() {
        return "ERROR".equals(status);
    }

    public String attribute(String key) {
        Object v = attributes.get(key);
        return v == null ? null : v.toString();
    }
}
