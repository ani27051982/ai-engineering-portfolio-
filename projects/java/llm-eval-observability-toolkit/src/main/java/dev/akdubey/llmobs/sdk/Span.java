package dev.akdubey.llmobs.sdk;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * A span being recorded. Set attributes, prompt, completion and retrieved context while the work runs, then
 * {@link #end()} it; ending redacts every text, cuts it to the {@link Limits} the collector accepts and hands an
 * immutable {@link SpanData} to the exporter.
 * Ending twice is a no-op. Use {@link #makeCurrent()} so that spans started inside become its children.
 *
 * @author Animesh Kumar Dubey
 */
public final class Span {

    /** Ids and names that the redactor leaves alone (docs/contract.md, Redaction at export). */
    private static final Set<String> UNREDACTED = Set.of(Attr.RUN_ID, Attr.GEN_AI_SYSTEM, Attr.GEN_AI_OPERATION,
            Attr.GEN_AI_REQUEST_MODEL, Attr.GEN_AI_RESPONSE_MODEL, Attr.GEN_AI_FINISH_REASONS);
    private static final Pattern PSEUDONYM = Pattern.compile("[0-9a-f]{16}");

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
            Redactor.Result p = redactor.redact(Text.storable(prompt));
            Redactor.Result c = redactor.redact(Text.storable(completion));
            List<String> ctx = retrievedContext == null ? null : retrievedContext.stream().limit(Limits.LIST_ITEMS)
                    .map(d -> d == null ? "" : clean(redactor, d, Limits.LIST_ITEM)).toList();
            Map<String, Object> attrs = new LinkedHashMap<>();
            attributes.forEach((key, value) -> attrs.put(key, export(redactor, key, value)));
            // Counts go on the span whenever there is text, zero included, so "no PII" is visible too.
            if (prompt != null) {
                attrs.put(Attr.REDACTIONS_PROMPT, p.count());
            }
            if (completion != null) {
                attrs.put(Attr.REDACTIONS_COMPLETION, c.count());
            }
            data = Limits.fit(new SpanData(context.traceId(), context.spanId(), parentSpanId,
                    clean(redactor, name, Limits.NAME), kind, startNanos, Math.max(endNanos, startNanos), status,
                    clean(redactor, statusMessage, Limits.STATUS_MESSAGE), attrs, Text.cut(p.text(), Limits.TEXT),
                    Text.cut(c.text(), Limits.TEXT), ctx));
        }
        tracer.onEnd(data);
    }

    /** Redacted first, then cut: a cut could split a number so that no pattern finds it any more. */
    private static String clean(Redactor redactor, String text, int max) {
        return text == null ? null : Text.cut(redactor.redact(Text.storable(text)).text(), max);
    }

    /** An attribute as it leaves the process: ids and the names of models stay, every other text is redacted. */
    private static Object export(Redactor redactor, String key, Object value) {
        if (Attr.USER.equals(key)) {
            String user = value.toString();
            return PSEUDONYM.matcher(user).matches() ? user : UserIds.pseudonymise(user);
        }
        int max = Limits.attribute(key);
        boolean keep = UNREDACTED.contains(key);
        return switch (value) {
            case Boolean b -> b;
            case Number n when Double.isFinite(n.doubleValue()) -> n;
            case List<?> list -> list.stream().limit(Limits.LIST_ITEMS).map(String::valueOf)
                    .map(s -> keep ? Text.cut(Text.storable(s), Math.min(max, Limits.LIST_ITEM))
                            : clean(redactor, s, Math.min(max, Limits.LIST_ITEM))).toList();
            default -> keep ? Text.cut(Text.storable(value.toString()), max) : clean(redactor, value.toString(), max);
        };
    }

    /** Restores the previous current span when closed. */
    public interface Scope extends AutoCloseable {
        @Override
        void close();
    }
}
