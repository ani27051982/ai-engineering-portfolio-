package dev.akdubey.llmobs.evals;

import dev.akdubey.llmobs.ingest.SpanListener;
import dev.akdubey.llmobs.store.StoreOutage;
import dev.akdubey.llmobs.store.StoredSpan;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The online evaluation without Kafka: one worker with a bounded queue. When it falls behind, new spans are skipped,
 * never ingest. While the store is down the worker waits with the span in hand; a span that fails for another reason
 * is logged and does not take the rest of its batch with it.
 *
 * @author Animesh Kumar Dubey
 */
public final class BackgroundEvaluation implements SpanListener {

    private static final Logger log = LoggerFactory.getLogger(BackgroundEvaluation.class);
    private static final Duration MAX_WAIT = Duration.ofSeconds(10);

    private final OnlineEvaluator online;
    private final Duration firstWait;
    private final ThreadPoolExecutor pool = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(10_000), Thread.ofVirtual().name("online-evals").factory(),
            (r, e) -> log.warn("online eval queue full, skipped"));

    public BackgroundEvaluation(OnlineEvaluator online) {
        this(online, Duration.ofMillis(500));
    }

    BackgroundEvaluation(OnlineEvaluator online, Duration firstWait) {
        this.online = online;
        this.firstWait = firstWait;
    }

    @Override
    public void stored(List<StoredSpan> spans) {
        pool.execute(() -> spans.forEach(this::evaluate));
    }

    private void evaluate(StoredSpan span) {
        Duration wait = firstWait;
        while (true) {
            try {
                online.evaluate(span);
                return;
            } catch (RuntimeException e) {
                if (!StoreOutage.is(e)) {
                    log.error("online evaluation failed span_id={} error={}", span.spanId(), e.toString());
                    return;
                }
                log.warn("store is down, online evaluation waits span_id={} wait_ms={}", span.spanId(), wait.toMillis());
            }
            try {
                Thread.sleep(wait);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            wait = wait.multipliedBy(2).compareTo(MAX_WAIT) > 0 ? MAX_WAIT : wait.multipliedBy(2);
        }
    }
}
