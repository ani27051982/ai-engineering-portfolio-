package dev.akdubey.llmobs.sdk;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Starts spans and keeps the current span per thread, so nested work (an agent step that calls tools, a
 * retrieval and the model) forms one tree without passing contexts around. Resource attributes such as the app
 * name are added to every span. The tracer never throws into the instrumented code: exporter failures are
 * logged and counted by the exporter.
 *
 * @author Animesh Kumar Dubey
 */
public final class Tracer {

    private static final Logger log = LoggerFactory.getLogger(Tracer.class);

    private final SpanExporter exporter;
    private final TimeSource time;
    private final IdGenerator ids;
    private final Redactor redactor;
    private final Map<String, Object> defaultAttributes;
    private final ThreadLocal<SpanContext> current = new ThreadLocal<>();

    public Tracer(SpanExporter exporter, TimeSource time, IdGenerator ids, Redactor redactor,
                  Map<String, Object> defaultAttributes) {
        this.exporter = exporter;
        this.time = time;
        this.ids = ids;
        this.redactor = redactor;
        this.defaultAttributes = Map.copyOf(defaultAttributes);
    }

    public static Tracer create(SpanExporter exporter, String app) {
        return new Tracer(exporter, TimeSource.system(), IdGenerator.random(), new Redactor(), Map.of(Attr.APP, app));
    }

    /** A child of the current span, or a new trace when there is none. */
    public Span startSpan(String name, String kind) {
        return startSpan(name, kind, current.get());
    }

    /** A child of {@code parent}, or a new trace when it is null. */
    public Span startSpan(String name, String kind, SpanContext parent) {
        String traceId = parent == null ? ids.traceId() : parent.traceId();
        Span span = new Span(this, new SpanContext(traceId, ids.spanId()), parent == null ? null : parent.spanId(),
                name, kind, time.nowNanos());
        defaultAttributes.forEach(span::setAttribute);
        return span;
    }

    /** Runs {@code body} inside a new current span; records an exception as the span's error and rethrows it. */
    public <T> T inSpan(String name, String kind, Function<Span, T> body) {
        Span span = startSpan(name, kind);
        try (Span.Scope ignored = span.makeCurrent()) {
            return body.apply(span);
        } catch (RuntimeException e) {
            span.recordException(e);
            throw e;
        } finally {
            span.end();
        }
    }

    public SpanContext currentContext() {
        return current.get();
    }

    Span.Scope makeCurrent(SpanContext context) {
        SpanContext previous = current.get();
        current.set(context);
        return () -> {
            if (previous == null) {
                current.remove();
            } else {
                current.set(previous);
            }
        };
    }

    void onEnd(SpanData span) {
        try {
            exporter.export(span);
        } catch (RuntimeException e) {
            log.warn("span exporter failed span_id={} error={}", span.spanId(), e.toString());
        }
    }

    public TimeSource time() {
        return time;
    }

    Redactor redactor() {
        return redactor;
    }

    public Map<String, Object> defaultAttributes() {
        return new LinkedHashMap<>(defaultAttributes);
    }

    /** A tracer with the same exporter, clock and ids but different resource attributes. */
    public Tracer withAttributes(Map<String, Object> attributes) {
        return new Tracer(exporter, time, ids, redactor, attributes);
    }
}
