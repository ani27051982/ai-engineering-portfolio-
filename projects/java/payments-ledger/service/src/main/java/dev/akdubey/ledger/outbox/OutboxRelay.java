package dev.akdubey.ledger.outbox;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * Moves events from the outbox to Kafka on one background thread. While the outbox has a backlog it publishes
 * batch after batch; when it is empty, or the broker is failing, it waits {@code interval} before the next try.
 * A broker outage therefore only grows the outbox; payments never wait on Kafka.
 *
 * <p>On shutdown it stops polling, runs one last drain (bounded by the producer's own timeouts) and then lets
 * Spring close the producer, which flushes it.
 *
 * @author Animesh Kumar Dubey
 */
public class OutboxRelay implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final Outbox outbox;
    private final OutboxPublisher publisher;
    private final int batchSize;
    private final Duration interval;
    private final Duration retention;
    private final Counter published;
    private final Counter failures;
    private final AtomicLong lastSuccessEpochMs = new AtomicLong();
    private volatile boolean running;
    private Thread worker;
    private Instant nextPurge = Instant.EPOCH;

    public OutboxRelay(Outbox outbox, OutboxPublisher publisher, int batchSize, Duration interval,
                       Duration retention, MeterRegistry meters) {
        this.outbox = outbox;
        this.publisher = publisher;
        this.batchSize = batchSize;
        this.interval = interval;
        this.retention = retention;
        this.published = Counter.builder("ledger.outbox.published").description("Outbox events confirmed by Kafka")
                .register(meters);
        this.failures = Counter.builder("ledger.outbox.publish.failures")
                .description("Relay batches stopped by a failed send").register(meters);
        Gauge.builder("ledger.outbox.pending", outbox, o -> safePending(o))
                .description("Events recorded but not yet confirmed by Kafka").register(meters);
    }

    private static double safePending(Outbox outbox) {
        try {
            return outbox.pendingCount();
        } catch (RuntimeException e) {
            return Double.NaN;
        }
    }

    /**
     * One relay pass: publishes batches until the outbox is empty or a send fails.
     *
     * @return messages published in this pass
     */
    public int drainOnce() {
        int total = 0;
        while (true) {
            int[] failedBefore = {0};
            int n;
            try {
                n = outbox.relayBatch(batchSize, batch -> {
                    OutboxPublisher.Result result = publisher.publish(batch);
                    if (result.failedId() != null) {
                        failedBefore[0] = 1;
                        log.warn("Outbox relay: message {} not confirmed ({}); {} of {} published, will retry",
                                result.failedId(), result.error(), result.publishedIds().size(), batch.size());
                    }
                    return result;
                });
            } catch (RuntimeException e) {
                failures.increment();
                log.warn("Outbox relay pass failed: {}", e.getMessage());
                return total;
            }
            total += n;
            published.increment(n);
            if (n > 0) {
                lastSuccessEpochMs.set(System.currentTimeMillis());
            }
            if (failedBefore[0] == 1) {
                failures.increment();
                return total;
            }
            if (n < batchSize) {
                return total;
            }
        }
    }

    private void loop() {
        while (running) {
            drainOnce();
            purgeIfDue();
            try {
                Thread.sleep(interval);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private void purgeIfDue() {
        Instant now = Instant.now();
        if (now.isBefore(nextPurge)) {
            return;
        }
        nextPurge = now.plus(Duration.ofMinutes(10));
        try {
            int purged = outbox.purgePublished(retention);
            if (purged > 0) {
                log.info("Outbox relay: purged {} published events older than {}", purged, retention);
            }
        } catch (RuntimeException e) {
            log.warn("Outbox purge failed: {}", e.getMessage());
        }
    }

    public long publishedCount() {
        return (long) published.count();
    }

    public long failureCount() {
        return (long) failures.count();
    }

    public long pendingCount() {
        return outbox.pendingCount();
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        worker = Thread.ofPlatform().name("outbox-relay").daemon(true).start(this::loop);
        log.info("Outbox relay started: batch {} every {} when idle", batchSize, interval);
    }

    @Override
    public synchronized void stop() {
        if (!running) {
            return;
        }
        running = false;
        worker.interrupt();
        try {
            worker.join(Duration.ofSeconds(15));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        int last = drainOnce();
        log.info("Outbox relay stopped after a final drain of {} events; {} still pending", last,
                (long) safePending(outbox));
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /**
     * Lifecycles stop from the highest phase down: the Kafka listener containers (MAX - 100) and the web server
     * (MAX - 1024 and MAX - 2048) stop first, so the final drain here sees every event they produced.
     */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 4096;
    }
}
