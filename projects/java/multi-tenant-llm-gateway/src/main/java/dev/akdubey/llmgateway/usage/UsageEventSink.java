package dev.akdubey.llmgateway.usage;

/**
 * Where the request path hands off each {@link UsageEvent}. Implementations must never block or
 * throw: the request has already been answered.
 *
 * @author Animesh Kumar Dubey
 */
public interface UsageEventSink {

    void accept(UsageEvent event);

    /** The offline default: usage stays in the in-memory tracker and audit ring buffer. */
    UsageEventSink NONE = event -> {
    };
}
