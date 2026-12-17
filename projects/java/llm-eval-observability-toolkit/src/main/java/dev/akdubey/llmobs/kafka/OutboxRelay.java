package dev.akdubey.llmobs.kafka;

import dev.akdubey.llmobs.store.OutboxMessage;
import dev.akdubey.llmobs.store.Store;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

/**
 * Publishes the transactional outbox to Kafka in id order. A batch is sent with the idempotent producer and
 * marked as published only after the broker acknowledged it; on a failure the unacknowledged rest stays in the
 * outbox for the next round (at-least-once, consumers deduplicate). With Postgres, rows are claimed with
 * {@code FOR UPDATE SKIP LOCKED}, so several replicas can relay at the same time.
 *
 * @author Animesh Kumar Dubey
 */
public final class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final Store store;
    private final KafkaTemplate<String, String> kafka;
    private final int batchSize;
    private final AtomicLong published = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();

    public OutboxRelay(Store store, KafkaTemplate<String, String> kafka, int batchSize) {
        this.store = store;
        this.kafka = kafka;
        this.batchSize = batchSize;
    }

    /** One relay round; returns the number of messages published. */
    public int relayOnce() {
        try {
            int n = store.relayOutbox(batchSize, this::publish);
            published.addAndGet(n);
            return n;
        } catch (RuntimeException e) {
            failures.incrementAndGet();
            log.warn("outbox relay round failed error={}", e.toString());
            return 0;
        }
    }

    List<OutboxMessage> publish(List<OutboxMessage> batch) {
        List<CompletableFuture<SendResult<String, String>>> sends = new ArrayList<>();
        for (OutboxMessage m : batch) {
            ProducerRecord<String, String> record = new ProducerRecord<>(m.topic(), m.key(), m.payload());
            m.headers().forEach((k, v) -> record.headers().add(k, v.getBytes(StandardCharsets.UTF_8)));
            sends.add(kafka.send(record));
        }
        List<OutboxMessage> done = new ArrayList<>();
        for (int i = 0; i < batch.size(); i++) {
            try {
                sends.get(i).get(10, TimeUnit.SECONDS);
                done.add(batch.get(i));
            } catch (Exception e) {
                failures.incrementAndGet();
                log.warn("outbox publish failed id={} topic={} error={}", batch.get(i).id(), batch.get(i).topic(),
                        e.toString());
                break;
            }
        }
        return done;
    }

    public long published() {
        return published.get();
    }

    public long failures() {
        return failures.get();
    }
}
