package dev.frauddecisioning.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.frauddecisioning.outbox.OutboxMessage;
import dev.frauddecisioning.outbox.OutboxPublisher;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

/**
 * Tests for the Kafka outbox publisher: record keys and headers, failed sends
 * and acknowledgement timeouts.
 *
 * @author Animesh Kumar Dubey
 */
class KafkaOutboxPublisherTest {

    private static OutboxMessage message(long id, String tx, String account) {
        return new OutboxMessage(id, "00000000-0000-3000-8000-00000000000" + id, "DECISION", tx, account,
                "{\"transactionId\":\"" + tx + "\"}");
    }

    private static String header(ProducerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    @Test
    void mapsAnOutboxMessageToAKeyedRecordWithHeaders() {
        KafkaOutboxPublisher publisher = new KafkaOutboxPublisher(null, "fraud.decisions", Duration.ofSeconds(1));

        ProducerRecord<String, String> record = publisher.toRecord(message(42, "tx-9", "acct-7"));

        assertThat(record.topic()).isEqualTo("fraud.decisions");
        assertThat(record.key()).isEqualTo("acct-7");
        assertThat(record.partition()).isNull();
        assertThat(record.value()).isEqualTo("{\"transactionId\":\"tx-9\"}");
        assertThat(header(record, MessageHeaders.CORRELATION_ID)).isEqualTo("tx-9");
        assertThat(header(record, MessageHeaders.EVENT_TYPE)).isEqualTo("DECISION");
        assertThat(header(record, MessageHeaders.SCHEMA_VERSION)).isEqualTo("1");
        assertThat(header(record, MessageHeaders.OUTBOX_ID)).isEqualTo("42");
        assertThat(header(record, MessageHeaders.EVENT_ID)).endsWith("42");
    }

    @Test
    @SuppressWarnings("unchecked")
    void reportsTheConfirmedPrefixWhenASendFails() {
        KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send(any(ProducerRecord.class))).thenAnswer(inv -> {
            ProducerRecord<String, String> r = inv.getArgument(0);
            if (r.value().contains("tx-2")) {
                return CompletableFuture.failedFuture(new TimeoutException("Expiring 1 record(s)"));
            }
            return CompletableFuture.completedFuture(new SendResult<>(r, null));
        });
        KafkaOutboxPublisher publisher = new KafkaOutboxPublisher(template, "t", Duration.ofSeconds(1));

        OutboxPublisher.Result result = publisher.publish(List.of(message(1, "tx-1", "a"), message(2, "tx-2", "a"),
                message(3, "tx-3", "a")));

        assertThat(result.publishedIds()).containsExactly(1L);
        assertThat(result.failedId()).isEqualTo(2L);
        assertThat(result.error()).contains("TimeoutException");
    }

    @Test
    @SuppressWarnings("unchecked")
    void aBrokerThatNeverAnswersIsReportedAfterTheAckTimeout() {
        KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send(any(ProducerRecord.class))).thenReturn(new CompletableFuture<>());
        KafkaOutboxPublisher publisher = new KafkaOutboxPublisher(template, "t", Duration.ofMillis(50));

        OutboxPublisher.Result result = publisher.publish(List.of(message(1, "tx-1", "a")));

        assertThat(result.publishedIds()).isEmpty();
        assertThat(result.failedId()).isEqualTo(1L);
        assertThat(result.error()).contains("no broker acknowledgement");
    }

    @Test
    @SuppressWarnings("unchecked")
    void aSendThatFailsAtOnceStopsTheBatchSoTheRestIsNotTried() {
        KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send(any(ProducerRecord.class))).thenAnswer(inv -> {
            ProducerRecord<String, String> r = inv.getArgument(0);
            if (r.value().contains("tx-1")) {
                return CompletableFuture.completedFuture(new SendResult<>(r, null));
            }
            return CompletableFuture.failedFuture(
                    new TimeoutException("Topic t not present in metadata after 2000 ms."));
        });
        KafkaOutboxPublisher publisher = new KafkaOutboxPublisher(template, "t", Duration.ofSeconds(1));

        OutboxPublisher.Result result = publisher.publish(List.of(message(1, "tx-1", "a"), message(2, "tx-2", "a"),
                message(3, "tx-3", "a"), message(4, "tx-4", "a")));

        assertThat(result.publishedIds()).containsExactly(1L);
        assertThat(result.failedId()).isEqualTo(2L);
        verify(template, times(2)).send(any(ProducerRecord.class));
    }
}
