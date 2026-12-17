package dev.akdubey.llmobs.sdk;

/**
 * Receives finished spans. {@link #export} must never block the caller for long or throw: the instrumented
 * application must not slow down or fail because telemetry is unavailable.
 *
 * @author Animesh Kumar Dubey
 */
public interface SpanExporter extends AutoCloseable {

    void export(SpanData span);

    /** Sends everything queued so far; returns when done or given up. */
    default void flush() {
    }

    @Override
    default void close() {
        flush();
    }

    SpanExporter NOOP = span -> { };
}
