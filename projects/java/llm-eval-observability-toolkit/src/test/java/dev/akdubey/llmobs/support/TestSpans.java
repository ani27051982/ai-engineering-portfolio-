package dev.akdubey.llmobs.support;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.Map;

/**
 * Builds span-batch JSON for tests, in the wire format of {@code schemas/span.v1.schema.json}.
 *
 * @author Animesh Kumar Dubey
 */
public final class TestSpans {

    public static final ObjectMapper JSON = new ObjectMapper();
    public static final Instant T0 = Instant.parse("2026-12-01T10:00:00Z");

    private TestSpans() {
    }

    public static long nanos(Instant t) {
        return t.getEpochSecond() * 1_000_000_000L + t.getNano();
    }

    public static String hex(int n, int len) {
        return String.format("%0" + len + "x", n);
    }

    /** An llm span starting {@code startMs} after T0 and lasting {@code durationMs}. */
    public static ObjectNode llm(String traceId, String spanId, String parent, String route, String model,
                                 long startMs, long durationMs, String completion) {
        ObjectNode s = span(traceId, spanId, parent, "chat " + model, "llm", startMs, durationMs);
        ObjectNode a = (ObjectNode) s.get("attributes");
        a.put("gen_ai.system", "standin");
        a.put("gen_ai.operation.name", "chat");
        a.put("gen_ai.request.model", model);
        a.put("gen_ai.response.model", model);
        a.put("gen_ai.usage.input_tokens", 1000);
        a.put("gen_ai.usage.output_tokens", 200);
        a.putArray("gen_ai.response.finish_reasons").add("stop");
        a.put("gen_ai.prompt", "Answer the customer about order BF-1.");
        if (completion != null) {
            a.put("gen_ai.completion", completion);
            a.put("llmobs.redactions.completion", 0);
        }
        if (route != null) {
            a.put("app.route", route);
        }
        a.put("app.name", "support-bot");
        return s;
    }

    public static ObjectNode span(String traceId, String spanId, String parent, String name, String kind,
                                  long startMs, long durationMs) {
        ObjectNode s = JSON.createObjectNode();
        s.put("trace_id", traceId);
        s.put("span_id", spanId);
        if (parent == null) {
            s.putNull("parent_span_id");
        } else {
            s.put("parent_span_id", parent);
        }
        s.put("name", name);
        s.put("kind", kind);
        long start = nanos(T0) + startMs * 1_000_000L;
        s.put("start_time_unix_nano", start);
        s.put("end_time_unix_nano", start + durationMs * 1_000_000L);
        s.putObject("status").put("code", "OK");
        s.putObject("attributes");
        return s;
    }

    public static ObjectNode batch(ObjectNode... spans) {
        ObjectNode b = JSON.createObjectNode();
        b.set("resource", JSON.valueToTree(Map.of("service.name", "test-service")));
        var arr = b.putArray("spans");
        for (ObjectNode s : spans) {
            arr.add(s);
        }
        return b;
    }

    public static ObjectNode error(ObjectNode span, String type) {
        ((ObjectNode) span.get("status")).put("code", "ERROR").put("message", "upstream failed");
        ObjectNode a = (ObjectNode) span.get("attributes");
        a.remove("gen_ai.usage.input_tokens");
        a.remove("gen_ai.usage.output_tokens");
        a.remove("gen_ai.completion");
        a.put("error.type", type);
        return span;
    }
}
