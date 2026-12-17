package dev.akdubey.llmobs.store;

/**
 * Filters of {@code GET /v1/traces}. route, app and model match any span of the trace; status is {@code OK} or
 * {@code ERROR} for the whole trace; minLatencyMs compares with the trace duration. Null means no filter.
 *
 * @author Animesh Kumar Dubey
 */
public record TraceFilter(String route, String app, String model, String status, Double minLatencyMs) {

    public static TraceFilter none() {
        return new TraceFilter(null, null, null, null, null);
    }
}
