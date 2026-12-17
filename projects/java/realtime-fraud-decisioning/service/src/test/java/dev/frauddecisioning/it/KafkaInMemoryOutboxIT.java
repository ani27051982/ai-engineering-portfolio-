package dev.frauddecisioning.it;

import static dev.frauddecisioning.TestData.T0;
import static dev.frauddecisioning.TestData.tx;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.frauddecisioning.config.KafkaConfig;
import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.events.DecisionEvent;
import dev.frauddecisioning.messaging.DecisionEventMessage;
import dev.frauddecisioning.messaging.InvalidMessageException;
import dev.frauddecisioning.messaging.MessageCodec;
import dev.frauddecisioning.messaging.MessageHeaders;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.http.MediaType;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

/**
 * Kafka only (KAFKA_BOOTSTRAP_SERVERS): the in-memory event log acts as the outbox, the relay publishes to a real
 * broker, the notifier consumes, and a poison message goes to the dead-letter topic. Topics and groups are unique
 * to the run and deleted afterwards.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "KAFKA_BOOTSTRAP_SERVERS", matches = ".+")
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("kafka")
@DirtiesContext
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class KafkaInMemoryOutboxIT {

    static final String RUN = IntegrationSupport.runId();
    static final String DECISIONS = "it-" + RUN + ".fraud.decisions";
    static final String RESOLUTIONS = "it-" + RUN + ".fraud.review-resolutions";

    @DynamicPropertySource
    static void kafka(DynamicPropertyRegistry r) {
        r.add("spring.kafka.bootstrap-servers", IntegrationSupport::bootstrap);
        r.add("fraud.kafka.topics.decisions", () -> DECISIONS);
        r.add("fraud.kafka.topics.resolutions", () -> RESOLUTIONS);
        r.add("fraud.kafka.notifier.group-id", () -> "it-" + RUN + "-notifier");
        r.add("fraud.kafka.resolutions.group-id", () -> "it-" + RUN + "-resolutions");
        r.add("fraud.kafka.relay.interval", () -> "50ms");
        r.add("fraud.kafka.retry.initial-interval", () -> "50ms");
        // Consumers must not re-create the topics the cleanup deletes.
        r.add("spring.kafka.consumer.properties.allow.auto.create.topics", () -> "false");
    }

    @Autowired
    private MockMvc mvc;
    @Autowired
    private KafkaListenerEndpointRegistry listeners;
    private final MessageCodec codec = new MessageCodec();

    @AfterAll
    void cleanUp() {
        listeners.stop(); // no consumer left polling the topics while they are deleted

        IntegrationSupport.deleteTopics(List.of(DECISIONS, DECISIONS + ".DLT", RESOLUTIONS, RESOLUTIONS + ".DLT"));
    }

    private void score(String id, String account, String amount, String category, String country, String device,
                       String timestamp) throws Exception {
        mvc.perform(post("/v1/transactions/score").contentType(MediaType.APPLICATION_JSON).content("""
                        {"transactionId":"%s","accountId":"%s","amount":%s,"currency":"USD",
                         "merchantCategory":"%s","country":"%s","deviceId":"%s","timestamp":"%s"}
                        """.formatted(id, account, amount, category, country, device, timestamp)))
                .andExpect(status().isOk());
    }

    private boolean caseIs(String id, String status) {
        try {
            return mvc.perform(get("/v1/cases/" + id)).andReturn().getResponse().getContentAsString()
                    .contains("\"status\":\"" + status + "\"");
        } catch (Exception e) {
            return false;
        }
    }

    @Test
    void decisionsArePublishedKeyedByAccountAndTheNotifierOpensACase() throws Exception {
        score("k-1", "acct-k", "42.50", "grocery", "US", "dev-a", "2026-12-01T14:05:00Z");
        score("k-2", "acct-k", "899.00", "electronics", "GB", "dev-b", "2026-12-02T02:10:00Z");

        List<ConsumerRecord<String, String>> records = IntegrationSupport.readUntil(DECISIONS,
                rs -> rs.stream().filter(r -> "acct-k".equals(r.key())).count() >= 2, IntegrationSupport.WAIT);

        List<ConsumerRecord<String, String>> mine = records.stream().filter(r -> "acct-k".equals(r.key())).toList();
        assertThat(mine).hasSize(2);
        assertThat(mine).extracting(ConsumerRecord::partition).as("one key, one partition").containsOnly(
                mine.get(0).partition());
        assertThat(mine).extracting(r -> IntegrationSupport.header(r, MessageHeaders.CORRELATION_ID))
                .containsExactly("k-1", "k-2");
        DecisionEventMessage second = codec.decodeDecisionEvent(mine.get(1).value());
        assertThat(second.decision()).isEqualTo("REVIEW");
        assertThat(IntegrationSupport.header(mine.get(1), MessageHeaders.SCHEMA_VERSION)).isEqualTo("1");
        assertThat(IntegrationSupport.header(mine.get(1), MessageHeaders.EVENT_ID)).isEqualTo(second.eventId());

        IntegrationSupport.await("case k-2 to open", () -> caseIs("k-2", "OPEN"));
        mvc.perform(get("/v1/admin/messaging"))
                .andExpect(jsonPath("$.outbox.pending").value(0))
                .andExpect(jsonPath("$.outbox.relayRunning").value(true));
    }

    @Test
    void aPoisonMessageIsDeadLetteredWithItsErrorAndThePartitionMovesOn() throws Exception {
        IntegrationSupport.send(DECISIONS, "acct-p", "this is not json");
        String valid = codec.encodeDecisionEvent(new DecisionEvent(1, DecisionEvent.Type.DECISION,
                Instant.parse("2026-12-16T09:00:00Z"), "p-2", "acct-p", tx("p-2", "acct-p", "500.00", T0),
                Decision.REVIEW, 0.6, List.of("NEW_DEVICE"), false, "fraud-lr-1.0.0"));
        IntegrationSupport.send(DECISIONS, "acct-p", valid);

        List<ConsumerRecord<String, String>> dlt = IntegrationSupport.readUntil(DECISIONS + ".DLT",
                rs -> rs.stream().anyMatch(r -> "this is not json".equals(r.value())), IntegrationSupport.WAIT);

        ConsumerRecord<String, String> dead = dlt.stream().filter(r -> "this is not json".equals(r.value()))
                .findFirst().orElseThrow();
        assertThat(dead.key()).isEqualTo("acct-p");
        assertThat(IntegrationSupport.header(dead, "kafka_dlt-exception-cause-fqcn"))
                .isEqualTo(InvalidMessageException.class.getName());
        assertThat(IntegrationSupport.header(dead, KafkaConfig.DLT_ERROR_CLASS_HEADER))
                .isEqualTo(InvalidMessageException.class.getName());
        assertThat(IntegrationSupport.header(dead, KafkaConfig.DLT_ERROR_HEADER)).startsWith("Not valid JSON");
        assertThat(IntegrationSupport.header(dead, "kafka_dlt-original-topic")).isEqualTo(DECISIONS);
        assertThat(IntegrationSupport.header(dead, "kafka_dlt-original-consumer-group"))
                .isEqualTo("it-" + RUN + "-notifier");
        assertThat(ByteBuffer.wrap(dead.headers().lastHeader("kafka_dlt-original-offset").value()).getLong())
                .isGreaterThanOrEqualTo(0);

        IntegrationSupport.await("the message after the poison one to be processed", () -> caseIs("p-2", "OPEN"));
        mvc.perform(get("/v1/admin/messaging"))
                .andExpect(jsonPath("$.consumers['dlt|" + DECISIONS + "']").value(1));
    }
}
