package dev.akdubey.llmobs.kafka;

import dev.akdubey.llmobs.ingest.LlmobsMetrics;
import dev.akdubey.llmobs.store.OutboxMessage;
import dev.akdubey.llmobs.store.Store;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

/**
 * Publishes the transactional outbox to Kafka in id order. A batch is sent with the idempotent producer and
 * marked as published only after the broker acknowledged it; on a failure the rest stays in the outbox for the next
 * round (at-least-once, consumers deduplicate). An alert waits for the earlier one with its key, so "resolved" can
 * not overtake a "firing" that failed; spans do not wait, their consumer needs no order. A message the broker can never accept (too large) is marked as failed and
 * counted, and the relay goes on. One replica relays at a time ({@link Store#relayOutbox}).
 *
 * @author Animesh Kumar Dubey
 */
public final class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);
    private static final Duration ACK_TIMEOUT = Duration.ofSeconds(10);

    private final Store store;
    private final KafkaTemplate<String, String> kafka;
    private final LlmobsMetrics metrics;
    private final int batchSize;
    private final String alertsTopic;
    private final AtomicLong published = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();

    public OutboxRelay(Store store, KafkaTemplate<String, String> kafka, LlmobsMetrics metrics, int batchSize,
                       String alertsTopic) {
        this.store = store;
        this.metrics = metrics;
        this.kafka = kafka;
        this.batchSize = batchSize;
        this.alertsTopic = alertsTopic;
    }

    /** One relay round; returns the number of messages settled (published, or marked as failed for good). */
    public int relayOnce() {
        try {
            return store.relayOutbox(batchSize, this::publish);
        } catch (RuntimeException e) {
            failures.incrementAndGet();
            log.warn("outbox relay round failed error={}", e.toString());
            return 0;
        }
    }

    Store.Relayed publish(List<OutboxMessage> batch) {
        Round round = new Round();
        for (OutboxMessage m : batch) {
            if (m.topic().equals(alertsTopic) && round.holdsAlertOf(m.key())) {
                round.await();
            }
            if (round.stopped || !send(m, round)) {
                break;
            }
        }
        round.await();
        published.addAndGet(round.done.size());
        metrics.outboxFailed(round.refused.size());
        return new Store.Relayed(round.done, round.refused);
    }

    /** Hands one message to the producer; false when the broker cannot be reached. */
    private boolean send(OutboxMessage m, Round round) {
        ProducerRecord<String, String> record = new ProducerRecord<>(m.topic(), m.key(), m.payload());
        m.headers().forEach((k, v) -> record.headers().add(k, v.getBytes(StandardCharsets.UTF_8)));
        try {
            round.inFlight.put(m, kafka.send(record));
            return true;
        } catch (RuntimeException e) {
            // The producer checks the size itself and throws, instead of returning a failed future.
            return round.settleFailure(m, e);
        }
    }

    /** The state of one batch. */
    private final class Round {
        private final Map<OutboxMessage, CompletableFuture<SendResult<String, String>>> inFlight = new LinkedHashMap<>();
        private final List<OutboxMessage> done = new ArrayList<>();
        private final Map<OutboxMessage, String> refused = new LinkedHashMap<>();
        private boolean stopped;

        private boolean holdsAlertOf(String key) {
            return inFlight.keySet().stream().anyMatch(o -> o.topic().equals(alertsTopic) && o.key().equals(key));
        }

        /** Waits for everything in flight. Later messages that arrived although an earlier one failed are done too. */
        private void await() {
            long deadline = System.nanoTime() + ACK_TIMEOUT.toNanos();
            inFlight.forEach((m, future) -> {
                try {
                    future.get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                    done.add(m);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    stopped = true;
                } catch (ExecutionException | TimeoutException e) {
                    settleFailure(m, e);
                }
            });
            inFlight.clear();
        }

        /** Marks the message as refused for good (true: go on), or stops the round because the broker is in trouble. */
        private boolean settleFailure(OutboxMessage m, Exception e) {
            failures.incrementAndGet();
            // The template wraps what happened in "Send failed"; the reason is the innermost exception.
            String reason = NestedExceptionUtils.getMostSpecificCause(e).toString();
            boolean permanent = isPermanent(e);
            log.warn("outbox publish failed id={} topic={} permanent={} error={}", m.id(), m.topic(), permanent, reason);
            if (permanent) {
                refused.put(m, reason);
            } else {
                stopped = true;
            }
            return permanent;
        }
    }

    private static boolean isPermanent(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof RecordTooLargeException || t instanceof SerializationException
                    || t instanceof InvalidRecordException) {
                return true;
            }
        }
        return false;
    }

    public long published() {
        return published.get();
    }

    public long failures() {
        return failures.get();
    }
}
