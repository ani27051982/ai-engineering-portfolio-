package dev.frauddecisioning.messaging;

import dev.frauddecisioning.outbox.OutboxMessage;
import dev.frauddecisioning.outbox.OutboxPublisher;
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
 * Sends a batch of outbox messages to {@code fraud.decisions}: key = account id (one account's events stay on
 * one partition, in order), value = the validated JSON, plus event id, type, schema version and correlation
 * headers. The producer is idempotent with acks=all (application-kafka.yml), so broker-side retries neither
 * duplicate nor reorder records within a partition. All sends of a batch are in flight together; the result
 * is the confirmed prefix, so a failure in the middle leaves the rest in the outbox for the next pass. A send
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
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, null, m.key(), m.payload());
        record.headers()
                .add(header(MessageHeaders.EVENT_ID, m.eventId()))
                .add(header(MessageHeaders.EVENT_TYPE, m.eventType()))
                .add(header(MessageHeaders.SCHEMA_VERSION, Integer.toString(MessageCodec.SCHEMA_VERSION)))
                .add(header(MessageHeaders.CORRELATION_ID, m.transactionId()))
                .add(header(MessageHeaders.OUTBOX_ID, Long.toString(m.id())))
                .add(header(MessageHeaders.CONTENT_TYPE, "application/json"));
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
