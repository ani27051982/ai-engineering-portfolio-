package dev.akdubey.regrag.events;

import java.util.List;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Publishes outbox rows to Kafka. Each poll locks a batch with {@code FOR UPDATE SKIP LOCKED} (several replicas
 * share the work without double sending), sends every row keyed by request id with the idempotent producer, waits
 * for the broker acknowledgements and only then marks the rows published, in the same transaction. A crash after
 * the send and before the commit re-sends the batch: delivery is at least once, and the consumer deduplicates by
 * event id.
 *
 * @author Animesh Kumar Dubey
 */
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private record Row(long id, String topic, String key, String payload) {
    }

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final KafkaTemplate<String, String> kafka;
    private final int batch;

    public OutboxRelay(JdbcTemplate jdbc, TransactionTemplate tx, KafkaTemplate<String, String> kafka, int batch) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.kafka = kafka;
        this.batch = batch;
    }

    @Scheduled(fixedDelayString = "${regrag.kafka.outbox-poll-interval:500ms}")
    public void poll() {
        try {
            int sent;
            do {
                sent = publishBatch();
            } while (sent == batch);
        } catch (RuntimeException e) {
            log.warn("outbox relay failed, will retry: error=\"{}\"", e.getMessage());
        }
    }

    /** Publishes one batch and returns how many rows it sent. */
    public int publishBatch() {
        Integer n = tx.execute(status -> {
            List<Row> rows = jdbc.query("""
                    SELECT id, topic, event_key, payload::text FROM outbox
                    WHERE published_at IS NULL ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED
                    """, (rs, i) -> new Row(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4)), batch);
            if (rows.isEmpty()) {
                return 0;
            }
            var futures = rows.stream().map(r -> kafka.send(r.topic(), r.key(), r.payload())).toList();
            for (var f : futures) {
                try {
                    f.get(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("interrupted while publishing", e);
                } catch (Exception e) {
                    throw new IllegalStateException("kafka send failed: " + e.getMessage(), e);
                }
            }
            jdbc.batchUpdate("UPDATE outbox SET published_at = now() WHERE id = ?",
                    rows.stream().map(r -> new Object[] {r.id()}).toList());
            return rows.size();
        });
        int sent = n == null ? 0 : n;
        if (sent > 0) {
            log.info("outbox published: events={}", sent);
        }
        return sent;
    }

    public long pending() {
        Long n = jdbc.queryForObject("SELECT count(*) FROM outbox WHERE published_at IS NULL", Long.class);
        return n == null ? 0 : n;
    }
}
