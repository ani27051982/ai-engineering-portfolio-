package dev.akdubey.llmobs.sdk;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;

/**
 * The size limits of {@code schemas/span.v1.schema.json}. The collector refuses a span that breaks them, so the SDK
 * cuts long texts instead of losing the span (a failed call with a long error text is the one worth keeping).
 *
 * @author Animesh Kumar Dubey
 */
final class Limits {

    static final int NAME = 256;
    static final int STATUS_MESSAGE = 1024;
    /** The prompt and the completion. */
    static final int TEXT = 200_000;
    static final int LIST_ITEMS = 64;
    static final int LIST_ITEM = 8_192;
    /** The whole span as JSON in UTF-8. */
    static final int SPAN_BYTES = 900_000;

    private static final int ATTRIBUTE = 32_768;
    private static final int SHORT_ATTRIBUTE = 256;
    private static final Set<String> SHORT = Set.of(Attr.GEN_AI_SYSTEM, Attr.GEN_AI_OPERATION,
            Attr.GEN_AI_REQUEST_MODEL, Attr.GEN_AI_RESPONSE_MODEL, Attr.GEN_AI_FINISH_REASONS, Attr.APP, Attr.ROUTE,
            Attr.USER, Attr.TOOL_NAME, Attr.VARIANT, Attr.RUN_ID, Attr.ERROR_TYPE);
    private static final ObjectMapper JSON = new ObjectMapper();

    private Limits() {
    }

    static int attribute(String key) {
        return SHORT.contains(key) ? SHORT_ATTRIBUTE : ATTRIBUTE;
    }

    /** Halves the span's longest texts until it fits; texts of up to a few hundred thousand characters pass as they are. */
    static SpanData fit(SpanData s) {
        long chars = length(s.prompt()) + length(s.completion())
                + (s.retrievedContext() == null ? 0 : s.retrievedContext().stream().mapToLong(String::length).sum())
                + s.attributes().values().stream().mapToLong(v -> v.toString().length()).sum();
        // A character is at most 6 bytes (an escaped control character), so most spans need no measuring.
        if (chars * 6 < SPAN_BYTES - 20_000) {
            return s;
        }
        SpanData fitted = s;
        for (int max = TEXT; size(fitted) > SPAN_BYTES && max > 0; max /= 2) {
            int text = max;
            List<String> docs = fitted.retrievedContext() == null ? null : fitted.retrievedContext().stream()
                    .map(d -> Text.cut(d, Math.max(1, text / LIST_ITEMS * 2))).toList();
            fitted = new SpanData(s.traceId(), s.spanId(), s.parentSpanId(), s.name(), s.kind(),
                    s.startTimeUnixNano(), s.endTimeUnixNano(), s.status(), s.statusMessage(), s.attributes(),
                    Text.cut(fitted.prompt(), text), Text.cut(fitted.completion(), text), docs);
        }
        return fitted;
    }

    private static long length(String text) {
        return text == null ? 0 : text.length();
    }

    private static int size(SpanData s) {
        try {
            return JSON.writeValueAsString(SpanWire.toJson(JSON, s)).getBytes(StandardCharsets.UTF_8).length;
        } catch (JsonProcessingException e) {
            return 0;
        }
    }
}
