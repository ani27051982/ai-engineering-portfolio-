package dev.akdubey.llmobs.sdk;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The wire format shared with the Python SDK and collector, defined by {@code schemas/span.v1.schema.json}: a
 * batch {@code {"resource": {...}, "spans": [...]}} where each span carries snake_case ids, Unix nano
 * timestamps, a status object and a flat attribute map. The prompt, the completion and the retrieved documents
 * travel as the attributes {@code gen_ai.prompt}, {@code gen_ai.completion} and
 * {@code llmobs.retrieval.documents}. This class is the only place that knows the field names.
 *
 * @author Animesh Kumar Dubey
 */
public final class SpanWire {

    public static final String SDK_NAME = "llmobs-java";
    public static final String SDK_VERSION = "0.1.0";

    private SpanWire() {
    }

    /** The resource object of a batch: who sent it. */
    public static Map<String, Object> resource(String serviceName) {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("service.name", serviceName);
        r.put("sdk.name", SDK_NAME);
        r.put("sdk.version", SDK_VERSION);
        return r;
    }

    public static ObjectNode toJson(ObjectMapper json, SpanData span) {
        ObjectNode n = json.createObjectNode();
        n.put("trace_id", span.traceId());
        n.put("span_id", span.spanId());
        if (span.parentSpanId() == null) {
            n.putNull("parent_span_id");
        } else {
            n.put("parent_span_id", span.parentSpanId());
        }
        n.put("name", span.name());
        n.put("kind", span.kind());
        n.put("start_time_unix_nano", span.startTimeUnixNano());
        n.put("end_time_unix_nano", span.endTimeUnixNano());
        ObjectNode status = n.putObject("status");
        status.put("code", span.status());
        if (span.statusMessage() != null) {
            status.put("message", span.statusMessage());
        }
        ObjectNode attrs = n.putObject("attributes");
        span.attributes().forEach((k, v) -> putAttribute(json, attrs, k, v));
        if (span.prompt() != null) {
            attrs.put(Attr.GEN_AI_PROMPT, span.prompt());
        }
        if (span.completion() != null) {
            attrs.put(Attr.GEN_AI_COMPLETION, span.completion());
        }
        if (span.retrievedContext() != null) {
            ArrayNode docs = attrs.putArray(Attr.RETRIEVAL_DOCUMENTS);
            span.retrievedContext().forEach(docs::add);
        }
        return n;
    }

    /** Attribute values are strings, numbers, booleans or lists of strings; anything else becomes a string. */
    private static void putAttribute(ObjectMapper json, ObjectNode attrs, String key, Object v) {
        switch (v) {
            case null -> { }
            case String s -> attrs.put(key, s);
            case Integer i -> attrs.put(key, i);
            case Long l -> attrs.put(key, l);
            case Double d -> attrs.put(key, d);
            case Float f -> attrs.put(key, f);
            case Number num -> attrs.put(key, num.doubleValue());
            case Boolean b -> attrs.put(key, b);
            case List<?> list -> {
                ArrayNode arr = attrs.putArray(key);
                list.forEach(x -> arr.add(String.valueOf(x)));
            }
            default -> attrs.put(key, v.toString());
        }
    }

    public static ObjectNode batch(ObjectMapper json, Map<String, Object> resource, List<SpanData> spans) {
        ObjectNode batch = json.createObjectNode();
        batch.set("resource", json.valueToTree(resource));
        ArrayNode arr = batch.putArray("spans");
        spans.forEach(s -> arr.add(toJson(json, s)));
        return batch;
    }

    /** Reads one span that already passed schema validation. */
    public static SpanData fromJson(JsonNode n) {
        Map<String, Object> attributes = new LinkedHashMap<>();
        String prompt = null;
        String completion = null;
        List<String> docs = null;
        Iterator<Map.Entry<String, JsonNode>> it = n.path("attributes").fields();
        while (it.hasNext()) {
            Map.Entry<String, JsonNode> e = it.next();
            switch (e.getKey()) {
                case Attr.GEN_AI_PROMPT -> prompt = e.getValue().asText();
                case Attr.GEN_AI_COMPLETION -> completion = e.getValue().asText();
                case Attr.RETRIEVAL_DOCUMENTS -> {
                    docs = new ArrayList<>();
                    for (JsonNode d : e.getValue()) {
                        docs.add(d.asText());
                    }
                }
                default -> {
                    Object value = plain(e.getValue());
                    if (value != null) {
                        attributes.put(e.getKey(), value);
                    }
                }
            }
        }
        JsonNode status = n.path("status");
        return new SpanData(n.path("trace_id").asText(), n.path("span_id").asText(), textOrNull(n.get("parent_span_id")),
                n.path("name").asText(), n.path("kind").asText(), n.path("start_time_unix_nano").asLong(),
                n.path("end_time_unix_nano").asLong(), status.path("code").asText("UNSET"),
                textOrNull(status.get("message")), attributes, prompt, completion, docs);
    }

    private static Object plain(JsonNode v) {
        if (v.isIntegralNumber() && v.canConvertToLong()) {
            return v.asLong();
        }
        if (v.isNumber()) {
            return v.asDouble();
        }
        if (v.isBoolean()) {
            return v.asBoolean();
        }
        if (v.isArray()) {
            List<Object> out = new ArrayList<>();
            v.forEach(x -> out.add(plain(x)));
            return out;
        }
        if (v.isNull()) {
            return null;
        }
        return v.asText();
    }

    private static String textOrNull(JsonNode v) {
        return v == null || v.isNull() ? null : v.asText();
    }
}
