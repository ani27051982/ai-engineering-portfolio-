package dev.akdubey.llmobs.sdk;

import java.util.ArrayList;
import java.util.List;

/**
 * Keeps exported spans in a list, for tests and for in-process wiring.
 *
 * @author Animesh Kumar Dubey
 */
public final class InMemorySpanExporter implements SpanExporter {

    private final List<SpanData> spans = new ArrayList<>();

    @Override
    public synchronized void export(SpanData span) {
        spans.add(span);
    }

    public synchronized List<SpanData> spans() {
        return List.copyOf(spans);
    }

    public synchronized void clear() {
        spans.clear();
    }
}
