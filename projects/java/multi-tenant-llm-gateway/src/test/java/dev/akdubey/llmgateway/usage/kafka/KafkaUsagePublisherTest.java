package dev.akdubey.llmgateway.usage.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.akdubey.llmgateway.usage.AsyncUsageDispatcherTest;
import dev.akdubey.llmgateway.usage.UsageEvent;
import dev.akdubey.llmgateway.usage.UsageSchema;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.mock.MockProducerFactory;

/** The adapter's mapping, checked against Kafka's MockProducer in place of a broker.
 *
 * @author Animesh Kumar Dubey
 */
class KafkaUsagePublisherTest {

    static final ObjectMapper JSON = new ObjectMapper().registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private final UsageSchema schema = new UsageSchema();

    private KafkaUsagePublisher publisher(MockProducer<String, String> producer) {
        return new KafkaUsagePublisher(new KafkaTemplate<>(new MockProducerFactory<>(() -> producer)), JSON, schema,
                "gateway.usage");
    }

    static String header(ProducerRecord<String, String> r, String key) {
        return new String(r.headers().lastHeader(key).value(), StandardCharsets.UTF_8);
    }

    @Test
    void recordIsKeyedByTenantWithVersionAndCorrelationHeaders() throws Exception {
        MockProducer<String, String> producer = new MockProducer<>(true, new StringSerializer(), new StringSerializer());
        KafkaUsagePublisher publisher = publisher(producer);

        publisher.handle(AsyncUsageDispatcherTest.event("req_0123456789abcdef"));

        assertThat(producer.history()).hasSize(1);
        ProducerRecord<String, String> sent = producer.history().get(0);
        assertThat(sent.topic()).isEqualTo("gateway.usage");
        assertThat(sent.key()).isEqualTo("alpha");
        assertThat(header(sent, UsageHeaders.SCHEMA_VERSION)).isEqualTo("1");
        assertThat(header(sent, UsageHeaders.EVENT_TYPE)).isEqualTo("gateway.usage");
        assertThat(header(sent, UsageHeaders.REQUEST_ID)).isEqualTo("req_0123456789abcdef");
        assertThat(header(sent, UsageHeaders.CONTENT_TYPE)).isEqualTo("application/json");
        JsonNode value = JSON.readTree(sent.value());
        assertThat(schema.validate(value)).isEmpty();
        assertThat(value.get("occurredAt").asText()).isEqualTo("2026-12-16T10:00:00Z");
        // Plain decimal notation, never 2.3E-5.
        assertThat(sent.value()).contains("\"costUsd\":0.000023}");
        assertThat(publisher.stats()).containsEntry("sent", 1L).containsEntry("acked", 1L);
    }

    @Test
    void eventThatFailsItsSchemaIsNotSent() throws Exception {
        MockProducer<String, String> producer = new MockProducer<>(true, new StringSerializer(), new StringSerializer());
        KafkaUsagePublisher publisher = publisher(producer);
        UsageEvent bad = new UsageEvent(1, "not-a-request-id", Instant.now(), "alpha", "POST", "/v1/chat", 200, 1,
                null, null, null, false, false, 0, 0, 0, BigDecimal.ZERO);

        publisher.handle(bad);

        assertThat(producer.history()).isEmpty();
        assertThat(publisher.stats()).containsEntry("rejectedOnProduce", 1L).containsEntry("sent", 0L);
    }

    @Test
    void brokerErrorIsCountedNotThrown() throws Exception {
        MockProducer<String, String> producer = new MockProducer<>(false, new StringSerializer(), new StringSerializer());
        KafkaUsagePublisher publisher = publisher(producer);

        publisher.handle(AsyncUsageDispatcherTest.event("req_00000000000000aa"));
        producer.errorNext(new org.apache.kafka.common.errors.TimeoutException("broker down"));

        assertThat(publisher.stats()).containsEntry("sent", 1L).containsEntry("acked", 0L).containsEntry("failed", 1L);
    }
}
