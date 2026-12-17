package dev.akdubey.llmgateway.usage.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.akdubey.llmgateway.usage.AsyncUsageDispatcherTest;
import dev.akdubey.llmgateway.usage.UsageEvent;
import dev.akdubey.llmgateway.usage.UsageRecorder;
import dev.akdubey.llmgateway.usage.UsageSchema;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.kafka.support.Acknowledgment;

/**
 * Tests for the Kafka usage consumer: recording, duplicates, database failures
 * and poison records.
 *
 * @author Animesh Kumar Dubey
 */
class UsageAggregationConsumerTest {

    /** Stands in for the Postgres recorder. */
    static final class FakeRecorder extends UsageRecorder {
        final List<String> recorded = new ArrayList<>();
        Function<UsageEvent, Outcome> behaviour = e -> Outcome.RECORDED;

        FakeRecorder() {
            super(null, null);
        }

        @Override
        public Outcome record(UsageEvent e) {
            Outcome outcome = behaviour.apply(e);
            recorded.add(e.requestId());
            return outcome;
        }
    }

    static final class CountingAck implements Acknowledgment {
        int acks;

        @Override
        public void acknowledge() {
            acks++;
        }
    }

    private final FakeRecorder recorder = new FakeRecorder();
    private final UsageAggregationConsumer consumer =
            new UsageAggregationConsumer(recorder, KafkaUsagePublisherTest.JSON, new UsageSchema());

    private static ConsumerRecord<String, String> record(String key, String value, String version) {
        ConsumerRecord<String, String> r = new ConsumerRecord<>("gateway.usage", 0, 42L, key, value);
        if (version != null) {
            r.headers().add(new RecordHeader(UsageHeaders.SCHEMA_VERSION, version.getBytes(StandardCharsets.UTF_8)));
        }
        return r;
    }

    private static String validValue() throws Exception {
        return KafkaUsagePublisherTest.JSON.writeValueAsString(AsyncUsageDispatcherTest.event("req_00000000000000c1"));
    }

    @Test
    void validRecordIsRecordedThenAcknowledged() throws Exception {
        CountingAck ack = new CountingAck();
        consumer.onMessage(record("alpha", validValue(), "1"), ack);

        assertThat(recorder.recorded).containsExactly("req_00000000000000c1");
        assertThat(ack.acks).isEqualTo(1);
        assertThat(consumer.stats()).containsEntry("recorded", 1L);
    }

    @Test
    void redeliveredRecordIsAcknowledgedAndCountedAsDuplicate() throws Exception {
        recorder.behaviour = e -> UsageRecorder.Outcome.DUPLICATE;
        CountingAck ack = new CountingAck();
        consumer.onMessage(record("alpha", validValue(), "1"), ack);

        assertThat(ack.acks).isEqualTo(1);
        assertThat(consumer.stats()).containsEntry("duplicates", 1L).containsEntry("recorded", 0L);
    }

    @Test
    void databaseFailurePropagatesWithoutAcknowledging() throws Exception {
        recorder.behaviour = e -> {
            throw new org.springframework.dao.DataAccessResourceFailureException("db down");
        };
        CountingAck ack = new CountingAck();

        assertThatThrownBy(() -> consumer.onMessage(record("alpha", validValue(), "1"), ack))
                .isInstanceOf(org.springframework.dao.DataAccessResourceFailureException.class);
        assertThat(ack.acks).isZero();
        assertThat(consumer.stats()).containsEntry("failedAttempts", 1L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"no-header", "version-2", "not-json", "schema-violation", "key-mismatch"})
    void poisonRecordsAreRejectedWithoutTouchingTheDatabase(String kind) throws Exception {
        ConsumerRecord<String, String> poison = switch (kind) {
            case "no-header" -> record("alpha", validValue(), null);
            case "version-2" -> record("alpha", validValue(), "2");
            case "not-json" -> record("alpha", "{not json", "1");
            case "schema-violation" -> record("alpha", validValue().replace("\"status\":200", "\"status\":\"ok\""), "1");
            case "key-mismatch" -> record("beta", validValue(), "1");
            default -> throw new IllegalArgumentException(kind);
        };
        CountingAck ack = new CountingAck();

        assertThatThrownBy(() -> consumer.onMessage(poison, ack)).isInstanceOf(PoisonMessageException.class);
        assertThat(recorder.recorded).isEmpty();
        assertThat(ack.acks).isZero();
        assertThat(consumer.stats()).containsEntry("poison", 1L);
    }
}
