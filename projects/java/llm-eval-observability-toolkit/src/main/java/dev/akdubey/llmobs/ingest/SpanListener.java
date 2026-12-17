package dev.akdubey.llmobs.ingest;

import dev.akdubey.llmobs.store.StoredSpan;
import java.util.List;

/**
 * Called with the spans a batch newly stored, after the store committed them. The in-process online evaluator
 * listens here when Kafka is off; with Kafka the spans reach the evaluators through the outbox and the topic.
 *
 * @author Animesh Kumar Dubey
 */
@FunctionalInterface
public interface SpanListener {

    void stored(List<StoredSpan> spans);

    SpanListener NONE = spans -> { };
}
