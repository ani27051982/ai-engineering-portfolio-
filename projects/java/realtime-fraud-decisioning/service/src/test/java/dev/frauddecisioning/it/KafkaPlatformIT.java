package dev.frauddecisioning.it;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import dev.frauddecisioning.config.KafkaConfig;
import dev.frauddecisioning.config.PlatformEnvironmentPostProcessor;
import dev.frauddecisioning.messaging.DecisionEventMessage;
import dev.frauddecisioning.messaging.MessageCodec;
import dev.frauddecisioning.messaging.MessageHeaders;
import dev.frauddecisioning.messaging.ResolutionConflictException;
import dev.frauddecisioning.messaging.ReviewResolutionMessage;
import dev.frauddecisioning.support.TestRealm;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * The whole platform over real HTTP: Postgres (DATABASE_URL), Redis (REDIS_URL) and Kafka (KAFKA_BOOTSTRAP_SERVERS).
 * Scoring writes the decision and its outbox row atomically, the relay publishes them, the notifier consumes,
 * resolutions arrive over Kafka, retries of one transaction id store one decision, and bad messages are
 * dead-lettered. Own schema, key prefix, topics and groups per run; all removed afterwards.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "DATABASE_URL", matches = ".+")
@EnabledIfEnvironmentVariable(named = "REDIS_URL", matches = ".+")
@EnabledIfEnvironmentVariable(named = "KAFKA_BOOTSTRAP_SERVERS", matches = ".+")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles({"postgres", "redis", "kafka"})
@DirtiesContext
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class KafkaPlatformIT {

    static final String RUN = IntegrationSupport.runId();
    static final String SCHEMA = "it_" + RUN;
    static final String PREFIX = "fraud:it-" + RUN + ":";
    static final String DECISIONS = "it-" + RUN + ".fraud.decisions";
    static final String RESOLUTIONS = "it-" + RUN + ".fraud.review-resolutions";

    @DynamicPropertySource
    static void platform(DynamicPropertyRegistry r) {
        r.add("OIDC_ISSUER_URI", TestRealm.shared()::issuer);
        r.add("OIDC_AUDIENCE", () -> TestRealm.AUDIENCE);
        IntegrationSupport.jdbcProperties(SCHEMA).forEach((k, v) -> r.add(k, () -> v));
        r.add("spring.flyway.schemas", () -> SCHEMA);
        PlatformEnvironmentPostProcessor.redisProperties(System.getenv("REDIS_URL")).forEach((k, v) -> r.add(k, () -> v));
        r.add("fraud.redis.key-prefix", () -> PREFIX);
        r.add("spring.kafka.bootstrap-servers", IntegrationSupport::bootstrap);
        r.add("fraud.kafka.topics.decisions", () -> DECISIONS);
        r.add("fraud.kafka.topics.resolutions", () -> RESOLUTIONS);
        r.add("fraud.kafka.notifier.group-id", () -> "it-" + RUN + "-notifier");
        r.add("fraud.kafka.resolutions.group-id", () -> "it-" + RUN + "-resolutions");
        r.add("fraud.kafka.relay.interval", () -> "50ms");
        r.add("fraud.kafka.retry.initial-interval", () -> "50ms");
        r.add("spring.kafka.consumer.properties.allow.auto.create.topics", () -> "false");
    }

    @LocalServerPort
    private int port;
    @Autowired
    private JdbcTemplate sql;
    @Autowired
    private StringRedisTemplate redis;
    @Autowired
    private KafkaListenerEndpointRegistry listeners;
    private final HttpClient http = HttpClient.newHttpClient();
    private final MessageCodec codec = new MessageCodec();

    @AfterAll
    void cleanUp() {
        listeners.stop();
        IntegrationSupport.deleteTopics(List.of(DECISIONS, DECISIONS + ".DLT", RESOLUTIONS, RESOLUTIONS + ".DLT"));
        IntegrationSupport.deleteKeys(redis, PREFIX);
        try (HikariDataSource ds = IntegrationSupport.dataSource(SCHEMA)) {
            IntegrationSupport.dropSchema(ds, SCHEMA);
        }
    }

    private HttpResponse<String> call(String method, String path, String body) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + TestRealm.shared().person("sam", "analyst", "admin"));
        b.method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> score(String id, String account, String amount, String category, String country,
                                       String device, String timestamp) throws Exception {
        return call("POST", "/v1/transactions/score", """
                {"transactionId":"%s","accountId":"%s","amount":%s,"currency":"USD",
                 "merchantCategory":"%s","country":"%s","deviceId":"%s","timestamp":"%s"}
                """.formatted(id, account, amount, category, country, device, timestamp));
    }

    private long count(String query, Object... args) {
        return sql.queryForObject(query, Long.class, args);
    }

    private boolean caseIs(String id, String status) {
        try {
            return call("GET", "/v1/cases/" + id, null).body().contains("\"status\":\"" + status + "\"");
        } catch (Exception e) {
            return false;
        }
    }

    @Test
    void aReviewFlowsFromPostgresThroughKafkaAndBackAsAResolution() throws Exception {
        assertThat(score("p-1", "acct-p", "42.50", "grocery", "US", "dev-a", "2026-12-01T14:05:00Z").body())
                .contains("\"decision\":\"APPROVE\"");
        assertThat(score("p-2", "acct-p", "899.00", "electronics", "GB", "dev-b", "2026-12-02T02:10:00Z").body())
                .contains("\"decision\":\"REVIEW\"");

        // Written together by the scoring request.
        assertThat(count("SELECT count(*) FROM decisions WHERE account_id = 'acct-p'")).isEqualTo(2);
        assertThat(count("SELECT count(*) FROM review_cases WHERE transaction_id = 'p-2' AND status = 'PENDING'"))
                .isEqualTo(1);
        assertThat(count("SELECT count(*) FROM outbox WHERE partition_key = 'acct-p'")).isEqualTo(2);

        // Published by the relay, in order, on one partition.
        IntegrationSupport.await("the relay to publish both events",
                () -> count("SELECT count(*) FROM outbox WHERE partition_key = 'acct-p' AND published_at IS NOT NULL")
                        == 2);
        List<ConsumerRecord<String, String>> records = IntegrationSupport.readUntil(DECISIONS,
                rs -> rs.stream().filter(r -> "acct-p".equals(r.key())).count() >= 2, IntegrationSupport.WAIT)
                .stream().filter(r -> "acct-p".equals(r.key())).toList();
        assertThat(records).extracting(r -> IntegrationSupport.header(r, MessageHeaders.CORRELATION_ID))
                .containsExactly("p-1", "p-2");
        assertThat(records).extracting(ConsumerRecord::partition).containsOnly(records.get(0).partition());
        DecisionEventMessage review = codec.decodeDecisionEvent(records.get(1).value());
        assertThat(review.decision()).isEqualTo("REVIEW");

        // Consumed by the notifier group into its projection.
        IntegrationSupport.await("case p-2 to open", () -> caseIs("p-2", "OPEN"));
        assertThat(count("SELECT count(*) FROM processed_events")).isGreaterThanOrEqualTo(2);

        // An analyst's verdict arrives on the resolutions topic.
        IntegrationSupport.send(RESOLUTIONS, "p-2", codec.encodeResolution(
                new ReviewResolutionMessage(1, "res-1", "p-2", "DECLINE", "customer did not recognise it", "a-7")));
        IntegrationSupport.await("the review to be resolved", () -> count(
                "SELECT count(*) FROM review_cases WHERE transaction_id = 'p-2' AND status = 'RESOLVED'") == 1);
        IntegrationSupport.await("the case to close", () -> caseIs("p-2", "CLOSED"));
        assertThat(count("SELECT count(*) FROM outbox WHERE transaction_id = 'p-2' AND event_type = 'REVIEW_RESOLVED' "
                + "AND published_at IS NOT NULL")).isEqualTo(1);

        // Replay reads the decisions table.
        assertThat(call("POST", "/v1/admin/replay", null).body()).contains("\"eventsReplayed\":"
                + count("SELECT count(*) FROM decisions"));
    }

    @Test
    void concurrentRetriesOfOneTransactionIdStoreOneDecisionAndOneEvent() throws Exception {
        List<Future<HttpResponse<String>>> results = new ArrayList<>();
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
            for (int i = 0; i < 12; i++) {
                results.add(pool.submit(() -> {
                    start.await();
                    return score("dup-1", "acct-d", "20.00", "grocery", "US", "dev-a", "2026-12-03T10:00:00Z");
                }));
            }
            start.countDown();
            List<String> replayHeaders = new ArrayList<>();
            List<String> bodies = new ArrayList<>();
            for (Future<HttpResponse<String>> f : results) {
                HttpResponse<String> r = f.get();
                assertThat(r.statusCode()).isEqualTo(200);
                replayHeaders.add(r.headers().firstValue("Idempotent-Replay").orElseThrow());
                bodies.add(r.body());
            }
            assertThat(replayHeaders.stream().filter("false"::equals).count()).isEqualTo(1);
            assertThat(bodies).containsOnly(bodies.get(0));
        }
        assertThat(count("SELECT count(*) FROM decisions WHERE transaction_id = 'dup-1'")).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM outbox WHERE transaction_id = 'dup-1'")).isEqualTo(1);
        assertThat(redis.getExpire(PREFIX + "idem:dup-1")).isPositive();
        // The key is in the logical database named by REDIS_URL, read over a connection of the test's own.
        LettuceConnectionFactory own = IntegrationSupport.redisConnectionFactory(System.getenv("REDIS_URL"));
        try {
            assertThat(new StringRedisTemplate(own).getExpire(PREFIX + "idem:dup-1")).isPositive();
        } finally {
            own.destroy();
        }

        // A later retry (the in-process map no longer holds it) is answered from Postgres.
        HttpResponse<String> later = score("dup-1", "acct-d", "20.00", "grocery", "US", "dev-a",
                "2026-12-03T10:00:00Z");
        assertThat(later.headers().firstValue("Idempotent-Replay")).contains("true");
    }

    @Test
    void poisonAndConflictingMessagesAreDeadLettered() throws Exception {
        IntegrationSupport.send(DECISIONS, "acct-x", "{\"schemaVersion\":1,\"eventType\":\"DECISION\"}");
        score("c-1", "acct-c", "42.50", "grocery", "US", "dev-a", "2026-12-01T14:05:00Z");
        score("c-2", "acct-c", "899.00", "electronics", "GB", "dev-b", "2026-12-02T02:10:00Z");
        IntegrationSupport.await("review c-2 to be stored",
                () -> count("SELECT count(*) FROM review_cases WHERE transaction_id = 'c-2'") == 1);
        IntegrationSupport.send(RESOLUTIONS, "c-2", codec.encodeResolution(
                new ReviewResolutionMessage(1, "res-a", "c-2", "APPROVE", null, null)));
        IntegrationSupport.await("the first verdict", () -> count(
                "SELECT count(*) FROM review_cases WHERE transaction_id = 'c-2' AND status = 'RESOLVED'") == 1);
        // A second verdict that disagrees, and a redelivery of the first one.
        IntegrationSupport.send(RESOLUTIONS, "c-2", codec.encodeResolution(
                new ReviewResolutionMessage(1, "res-b", "c-2", "DECLINE", null, null)));
        IntegrationSupport.send(RESOLUTIONS, "c-2", codec.encodeResolution(
                new ReviewResolutionMessage(1, "res-a", "c-2", "APPROVE", null, null)));

        List<ConsumerRecord<String, String>> deadDecisions = IntegrationSupport.readUntil(DECISIONS + ".DLT",
                rs -> !rs.isEmpty(), IntegrationSupport.WAIT);
        assertThat(deadDecisions).singleElement().satisfies(r -> {
            assertThat(IntegrationSupport.header(r, KafkaConfig.DLT_ERROR_HEADER)).contains("required property");
            assertThat(IntegrationSupport.header(r, "kafka_dlt-original-topic")).isEqualTo(DECISIONS);
        });
        List<ConsumerRecord<String, String>> deadResolutions = IntegrationSupport.readUntil(RESOLUTIONS + ".DLT",
                rs -> !rs.isEmpty(), IntegrationSupport.WAIT);
        assertThat(deadResolutions).singleElement().satisfies(r -> {
            assertThat(r.value()).contains("res-b");
            assertThat(IntegrationSupport.header(r, KafkaConfig.DLT_ERROR_CLASS_HEADER))
                    .isEqualTo(ResolutionConflictException.class.getName());
        });
        assertThat(sql.queryForObject("SELECT outcome FROM review_cases WHERE transaction_id = 'c-2'", String.class))
                .isEqualTo("APPROVE");
        IntegrationSupport.await("the redelivered verdict to be acknowledged as a duplicate",
                () -> {
                    try {
                        return call("GET", "/v1/admin/messaging", null).body()
                                .contains("\"consumed|review-resolutions|duplicate\":1");
                    } catch (Exception e) {
                        return false;
                    }
                });
    }
}
