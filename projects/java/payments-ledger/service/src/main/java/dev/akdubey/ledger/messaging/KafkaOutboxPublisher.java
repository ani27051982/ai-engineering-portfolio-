package dev.akdubey.ledger.messaging;

import dev.akdubey.ledger.events.PaymentEventMessage;
import dev.akdubey.ledger.outbox.OutboxMessage;
import dev.akdubey.ledger.outbox.OutboxPublisher;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

/**
 * Sends a batch of outbox messages to {@code <prefix>.payment-events.v1}: key = payment id (one payment's events
 * stay on one partition, in order), value = the validated JSON, plus event id, type, schema version and outbox id
 * headers. The producer is idempotent with acks=all (application-kafka.yml), so broker-side retries neither
 * duplicate nor reorder records within a partition. All sends of a batch are in flight together; the result
 * is the confirmed prefix, so a failure in the middle leaves the rest in the outbox for the next pass. Records
 * after the failed one may have reached the broker already and are then sent again, so around a failure a payment's
 * events can arrive as 1, 3, 2, 3: consumers drop duplicates by event id and order by {@code sequence}. A send
 * that fails at once ends the batch, so an unreachable broker costs one max.block.ms per pass, not one per row.
 *
 * @author Animesh Kumar Dubey
 */
public class KafkaOutboxPublisher implements OutboxPublisher {

    private final KafkaTemplate<String, String> template;
    private final String topic;
    private final Duration ackTimeout;

    public KafkaOutboxPublisher(KafkaTemplate<String, String> template, String topic, Duration ackTimeout) {
        this.template = template;
        this.topic = topic;
        this.ackTimeout = ackTimeout;
    }

    public ProducerRecord<String, String> toRecord(OutboxMessage m) {
        ProducerRecord<String, String> record = new ProducerRecord<>(m.topic() == null ? topic : m.topic(), null, m.key(), m.payload());
        record.headers()
                .add(header("event-id", m.eventId()))
                .add(header("event-type", m.eventType()))
                .add(header("schema-version", Integer.toString(PaymentEventMessage.SCHEMA_VERSION)))
                .add(header("outbox-id", Long.toString(m.id())))
                .add(header("content-type", "application/json"));
        return record;
    }

    private static RecordHeader header(String name, String value) {
        return new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public Result publish(List<OutboxMessage> batch) {
        List<CompletableFuture<SendResult<String, String>>> sends = new ArrayList<>(batch.size());
        for (OutboxMessage m : batch) {
            CompletableFuture<SendResult<String, String>> send;
            try {
                send = template.send(toRecord(m));
            } catch (RuntimeException e) {
                send = CompletableFuture.failedFuture(e);
            }
            sends.add(send);
            // A send that failed at once (no metadata within max.block.ms: broker down or topic missing) would fail
            // the same way for every later record, costing max.block.ms each. Stop here; the rest stays queued.
            if (send.isCompletedExceptionally()) {
                break;
            }
        }
        long deadline = System.nanoTime() + ackTimeout.toNanos();
        List<Long> confirmed = new ArrayList<>(batch.size());
        for (int i = 0; i < sends.size(); i++) {
            try {
                long left = Math.max(0, deadline - System.nanoTime());
                sends.get(i).get(left, TimeUnit.NANOSECONDS);
                confirmed.add(batch.get(i).id());
            } catch (ExecutionException e) {
                return new Result(confirmed, batch.get(i).id(), rootMessage(e));
            } catch (TimeoutException e) {
                return new Result(confirmed, batch.get(i).id(), "no broker acknowledgement within " + ackTimeout);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return new Result(confirmed, batch.get(i).id(), "interrupted");
            }
        }
        return new Result(confirmed, null, null);
    }

    private static String rootMessage(Throwable e) {
        Throwable t = e;
        while (t.getCause() != null) {
            t = t.getCause();
        }
        return t.getClass().getSimpleName() + ": " + t.getMessage();
    }
}
