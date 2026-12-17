package dev.akdubey.llmobs.sdk;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * A span being recorded. Set attributes, prompt, completion and retrieved context while the work runs, then
 * {@link #end()} it; ending redacts the text fields and hands an immutable {@link SpanData} to the exporter.
 * Ending twice is a no-op. Use {@link #makeCurrent()} so that spans started inside become its children.
 *
 * @author Animesh Kumar Dubey
 */
public final class Span {

    private final Tracer tracer;
    private final SpanContext context;
    private final String parentSpanId;
    private final String name;
    private final String kind;
    private final long startNanos;
    private final Map<String, Object> attributes = new LinkedHashMap<>();
    private List<String> retrievedContext;
    private String prompt;
    private String completion;
    private String status = "OK";
    private String statusMessage;
    private boolean ended;

    Span(Tracer tracer, SpanContext context, String parentSpanId, String name, String kind, long startNanos) {
        this.tracer = tracer;
        this.context = context;
        this.parentSpanId = parentSpanId;
        this.name = name;
        this.kind = kind;
        this.startNanos = startNanos;
    }

    public SpanContext context() {
        return context;
    }

    public String traceId() {
        return context.traceId();
    }

    public String spanId() {
        return context.spanId();
    }

    public synchronized Span setAttribute(String key, Object value) {
        if (value == null) {
            attributes.remove(key);
        } else {
            attributes.put(key, value);
        }
        return this;
    }

    public synchronized Object attribute(String key) {
        return attributes.get(key);
    }

    public synchronized Span setPrompt(String prompt) {
        this.prompt = prompt;
        return this;
    }

    public synchronized Span setCompletion(String completion) {
        this.completion = completion;
        return this;
    }

    /** Attaches retrieved documents (possibly none) that the completion should be grounded in. */
    public synchronized Span addRetrievedContext(List<String> passages) {
        if (retrievedContext == null) {
            retrievedContext = new ArrayList<>();
        }
        retrievedContext.addAll(passages);
        return this;
    }

    /** Tags the span with a pseudonymous user id; the raw id never leaves the process. */
    public Span setUser(String rawUserId) {
        return setAttribute(Attr.USER, UserIds.pseudonymise(rawUserId));
    }

    /** Marks the span as failed; the message is redacted too, since exceptions can quote user input. */
    public synchronized Span setError(String type, String message) {
        this.status = "ERROR";
        this.statusMessage = message;
        attributes.put(Attr.ERROR_TYPE, type);
        return this;
    }

    public Span recordException(Throwable error) {
        return setError(error.getClass().getSimpleName(), error.getMessage() == null ? error.toString()
                : error.getMessage());
    }

    /** Makes this span the parent of spans started on this thread until the scope is closed. */
    public Scope makeCurrent() {
        return tracer.makeCurrent(context);
    }

    public void end() {
        end(tracer.time().nowNanos());
    }

    public void end(long endNanos) {
        SpanData data;
        synchronized (this) {
            if (ended) {
                return;
            }
            ended = true;
            Redactor redactor = tracer.redactor();
            Redactor.Result p = redactor.redact(prompt);
            Redactor.Result c = redactor.redact(completion);
            Redactor.Result m = redactor.redact(statusMessage);
            List<String> ctx = null;
            if (retrievedContext != null) {
                ctx = new ArrayList<>(retrievedContext.size());
                for (String passage : retrievedContext) {
                    ctx.add(redactor.redact(passage).text());
                }
            }
            Map<String, Object> attrs = new LinkedHashMap<>(attributes);
            // Counts go on the span whenever there is text, zero included, so "no PII" is visible too.
            if (prompt != null) {
                attrs.put(Attr.REDACTIONS_PROMPT, p.count());
            }
            if (completion != null) {
                attrs.put(Attr.REDACTIONS_COMPLETION, c.count());
            }
            data = new SpanData(context.traceId(), context.spanId(), parentSpanId, name, kind, startNanos,
                    Math.max(endNanos, startNanos), status, m.text(), attrs, p.text(), c.text(), ctx);
        }
        tracer.onEnd(data);
    }

    /** Restores the previous current span when closed. */
    public interface Scope extends AutoCloseable {
        @Override
        void close();
    }
}
