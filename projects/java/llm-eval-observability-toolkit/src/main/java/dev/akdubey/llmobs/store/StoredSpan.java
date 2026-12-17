package dev.akdubey.llmobs.store;

import dev.akdubey.llmobs.sdk.Attr;
import dev.akdubey.llmobs.sdk.SpanData;
import dev.akdubey.llmobs.sdk.TimeSource;
import java.math.BigDecimal;
import java.time.Instant;

/**
 * A span as the collector stored it: the accepted span (with the batch resource merged into its attributes),
 * plus what the collector derived: app (from {@code app.name}, else the resource {@code service.name}), route,
 * model ({@code gen_ai.request.model}), cost and the time it was received.
 *
 * @author Animesh Kumar Dubey
 */
public record StoredSpan(SpanData span, String app, String route, String model, BigDecimal costUsd,
                         Instant receivedAt) {

    public String spanId() {
        return span.spanId();
    }

    public String traceId() {
        return span.traceId();
    }

    public boolean isLlm() {
        return "llm".equals(span.kind());
    }

    public boolean isError() {
        return span.isError();
    }

    public long startNanos() {
        return span.startTimeUnixNano();
    }

    public long endNanos() {
        return span.endTimeUnixNano();
    }

    public Instant start() {
        return TimeSource.toInstant(span.startTimeUnixNano());
    }

    public Instant end() {
        return TimeSource.toInstant(span.endTimeUnixNano());
    }

    public double durationMs() {
        return Num.nanosToMs(span.endTimeUnixNano() - span.startTimeUnixNano());
    }

    public long inputTokens() {
        return longAttr(Attr.GEN_AI_INPUT_TOKENS);
    }

    public long outputTokens() {
        return longAttr(Attr.GEN_AI_OUTPUT_TOKENS);
    }

    public long longAttr(String key) {
        Object v = span.attributes().get(key);
        return v instanceof Number n ? n.longValue() : 0L;
    }
}
