package dev.akdubey.ledger.it;

import static org.assertj.core.api.Assertions.assertThat;

import dev.akdubey.ledger.config.LedgerProperties;
import dev.akdubey.ledger.metrics.LedgerMetrics;
import dev.akdubey.ledger.support.TestRealm;
import java.time.Duration;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import tools.jackson.databind.JsonNode;

/**
 * Postgres (DATABASE_URL) plus Kafka (KAFKA_BOOTSTRAP_SERVERS): the outbox relay publishes every payment event
 * keyed by payment id with an idempotent producer, the merchant-statements consumer group builds statements in
 * Postgres, a redelivered event is ignored, and a poison message lands on the dead-letter topic with the error in
 * its headers. Topics and the consumer group use the prefix it-<run>-ledger-java and are deleted afterwards.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "DATABASE_URL", matches = ".+")
@EnabledIfEnvironmentVariable(named = "KAFKA_BOOTSTRAP_SERVERS", matches = ".+")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles({"postgres", "kafka"})
@DirtiesContext
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class KafkaPlatformIT {

    static final String RUN = IntegrationSupport.runId();
    static final String SCHEMA = "it_" + RUN;
    static final String PREFIX = "it-" + RUN + "-ledger-java";
    static final String EVENTS = PREFIX + ".payment-events.v1";
    static final String DLT = EVENTS + ".dlt";

    @DynamicPropertySource
    static void platform(DynamicPropertyRegistry r) {
        IntegrationSupport.jdbcProperties(SCHEMA).forEach((k, v) -> r.add(k, () -> v));
        r.add("OIDC_ISSUER_URI", TestRealm.shared()::issuer);
        r.add("OIDC_AUDIENCE", () -> TestRealm.AUDIENCE);
        r.add("spring.flyway.schemas", () -> SCHEMA);
        r.add("spring.flyway.default-schema", () -> SCHEMA);
        r.add("spring.kafka.bootstrap-servers", IntegrationSupport::bootstrap);
        r.add("ledger.kafka.topic-prefix", () -> PREFIX);
        r.add("ledger.relay.interval", () -> "50ms");
        r.add("ledger.kafka.retry.initial-interval", () -> "50ms");
        // Consumers must not re-create the topics the cleanup deletes.
        r.add("spring.kafka.consumer.properties.allow.auto.create.topics", () -> "false");
    }

    @LocalServerPort
    int port;
    @Autowired
    JdbcTemplate jdbc;
    @Autowired
    LedgerMetrics metrics;
    @Autowired
    LedgerProperties props;
    @Autowired
    KafkaListenerEndpointRegistry listeners;
    @Autowired
    dev.akdubey.ledger.outbox.OutboxRelay relay;
    Http http;
    private static final tools.jackson.databind.ObjectMapper MAPPER =
            dev.akdubey.ledger.config.Json.newMapper();

    @BeforeAll
    void merchant() {
        http = new Http(port);
        assertThat(http.post("/v1/merchants", "m-k",
                "{\"id\":\"cobalt-cycles\",\"name\":\"Cobalt Cycles\",\"fee_bps\":250,\"fee_fixed\":25}").status())
                .isEqualTo(201);
    }

    @AfterAll
    void cleanUp() {
        listeners.stop();
        relay.stop(); // no relay pass against the schema while it is dropped
        IntegrationSupport.deleteTopics(List.of(EVENTS, DLT));
        jdbc.execute("DROP SCHEMA IF EXISTS " + SCHEMA + " CASCADE");
    }

    private long processed() {
        return jdbc.queryForObject("SELECT count(*) FROM processed_events WHERE consumer_group = ?", Long.class,
                props.kafka().statementsGroup());
    }

    private static int sequence(String json) {
        try {
            return MAPPER.readTree(json).path("sequence").asInt();
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    @Test
    void paymentEventsReachKafkaAndTheConsumerBuildsStatements() {
        String a = http.post("/v1/payments", "ka-" + RUN, "{\"merchant_id\":\"cobalt-cycles\",\"amount\":20000,"
                + "\"currency\":\"USD\",\"capture\":true}").json().path("id").asString();
        assertThat(http.post("/v1/payments/" + a + "/refunds", "kr-" + RUN, "{\"amount\":5000}").status())
                .isEqualTo(201);
        String b = http.post("/v1/payments", "kb-" + RUN, "{\"merchant_id\":\"cobalt-cycles\",\"amount\":700,"
                + "\"currency\":\"USD\"}").json().path("id").asString();
        assertThat(http.post("/v1/payments/" + b + "/void", "kv-" + RUN, "{}").status()).isEqualTo(200);
        long events = jdbc.queryForObject("SELECT count(*) FROM outbox", Long.class);
        assertThat(events).isEqualTo(7); // created, authorized, captured, refunded; created, authorized, voided

        IntegrationSupport.await("the outbox to drain", () -> jdbc.queryForObject(
                "SELECT count(*) FROM outbox WHERE published_at IS NULL", Long.class) == 0);
        List<ConsumerRecord<String, String>> records = IntegrationSupport.readUntil(EVENTS,
                rs -> rs.stream().filter(r -> r.key().equals(a) || r.key().equals(b)).count() >= events,
                Duration.ofSeconds(20));
        List<ConsumerRecord<String, String>> mine = records.stream()
                .filter(r -> r.key().equals(a) || r.key().equals(b)).toList();
        assertThat(mine).hasSize((int) events);
        // Keyed by payment id, so each payment's events share a partition and arrive in sequence order.
        assertThat(mine.stream().filter(r -> r.key().equals(a)).map(ConsumerRecord::partition).distinct())
                .hasSize(1);
        assertThat(mine.stream().filter(r -> r.key().equals(a))
                .map(r -> sequence(r.value())).toList())
                .containsExactly(1, 2, 3, 4);
        assertThat(IntegrationSupport.header(mine.get(0), "schema-version")).isEqualTo("1");
        assertThat(IntegrationSupport.header(mine.get(0), "event-id")).isNotBlank();

        IntegrationSupport.await("statements for all events", () -> processed() >= events);
        JsonNode statement = http.get("/v1/merchants/cobalt-cycles/statements").json().path("items").get(0);
        assertThat(statement.path("currency").asString()).isEqualTo("USD");
        assertThat(statement.path("captured_amount").asLong()).isEqualTo(20_000);
        assertThat(statement.path("refunded_amount").asLong()).isEqualTo(5_000);
        assertThat(statement.path("fee_amount").asLong()).isEqualTo(525);
        assertThat(statement.path("voided_count").asInt()).isEqualTo(1);
        assertThat(statement.path("events").asInt()).isEqualTo(7);

        // An at-least-once redelivery of an event already applied changes nothing.
        double duplicates = metrics.count("ledger.statements.events", "result", "duplicate");
        ConsumerRecord<String, String> replay = mine.get(2);
        try {
            IntegrationSupport.send(EVENTS, replay.key(), replay.value());
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        IntegrationSupport.await("the duplicate to be seen", () ->
                metrics.count("ledger.statements.events", "result", "duplicate") > duplicates);
        assertThat(processed()).isEqualTo(events);
        assertThat(http.get("/v1/merchants/cobalt-cycles/statements").json().path("items").get(0)
                .path("captured_amount").asLong()).isEqualTo(20_000);
    }

    @Test
    void aPoisonMessageGoesToTheDeadLetterTopic() throws Exception {
        IntegrationSupport.send(EVENTS, "pay_poison", "{\"schema_version\":1,\"event_type\":\"payment.oops\"}");
        List<ConsumerRecord<String, String>> dead = IntegrationSupport.readUntil(DLT,
                rs -> rs.stream().anyMatch(r -> "pay_poison".equals(r.key())), Duration.ofSeconds(30));
        ConsumerRecord<String, String> record = dead.stream().filter(r -> "pay_poison".equals(r.key()))
                .findFirst().orElseThrow(() -> new AssertionError("no dead letter for pay_poison"));
        assertThat(IntegrationSupport.header(record, "ledger-dlt-error-class")).contains("InvalidMessageException");
        assertThat(IntegrationSupport.header(record, "ledger-dlt-error")).isNotBlank();
        assertThat(metrics.registry().counter("ledger.kafka.dead.lettered").count()).isGreaterThanOrEqualTo(1.0);
    }
}
