package dev.akdubey.llmobs.sdk;

/**
 * The identity of a span that children need: its trace id and span id. Pass it explicitly to continue a
 * trace on another thread or in another process.
 *
 * @author Animesh Kumar Dubey
 */
public record SpanContext(String traceId, String spanId) {
}
