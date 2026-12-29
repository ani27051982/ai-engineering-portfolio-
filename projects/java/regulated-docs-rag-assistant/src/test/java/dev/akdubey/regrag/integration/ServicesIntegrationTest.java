package dev.akdubey.regrag.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.regrag.answer.ExtractiveGenerator;
import dev.akdubey.regrag.cache.AnswerCache;
import dev.akdubey.regrag.cache.RedisAnswerCache;
import dev.akdubey.regrag.cache.RedisEmbeddingCache;
import dev.akdubey.regrag.cache.RedisRateLimiter;
import dev.akdubey.regrag.pipeline.EmbeddingCache;
import dev.akdubey.regrag.pipeline.RagEngine;
import dev.akdubey.regrag.retrieval.ChunkIndex;
import dev.akdubey.regrag.retrieval.RankedChunk;
import dev.akdubey.regrag.retrieval.RetrievalMode;
import dev.akdubey.regrag.store.JdbcStatsStore;
import java.util.HashMap;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The service against real Postgres (pgvector), Redis and Kafka: the corpus in Postgres with SQL ranking, the
 * audit row and outbox row in one transaction, the relay, the idempotent consumer, the dead-letter topic, the
 * Redis answer cache, embedding cache and rate limiter, and Redis failing open.
 *
 * <p>Runs with {@code mvn -B verify -Pintegration} when {@code DATABASE_URL}, {@code REDIS_URL} and
 * {@code KAFKA_BOOTSTRAP_SERVERS} are set. Every run uses fresh topic names, a fresh consumer group and a fresh
 * Redis key prefix, and clears this service's own audit, outbox and stats tables first.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "DATABASE_URL", matches = "postgresql://.+")
@EnabledIfEnvironmentVariable(named = "REDIS_URL", matches = "rediss?://.+")
@EnabledIfEnvironmentVariable(named = "KAFKA_BOOTSTRAP_SERVERS", matches = ".+")
@SpringBootTest(properties = {"regrag.stores.auto-activate=true", "regrag.pipeline.generator=extractive",
        "regrag.kafka.outbox-poll-interval=200ms"})
@AutoConfigureMockMvc
class ServicesIntegrationTest {

    private static final String RUN = UUID.randomUUID().toString().substring(0, 8);
    private static final String TOPIC = "regrag-java.it-" + RUN + ".answers.v1";
    private static final String DLT = TOPIC + ".dlt";
    private static final String PREFIX = "regrag-java:it-" + RUN + ":";

    @DynamicPropertySource
    static void isolate(DynamicPropertyRegistry r) {
        r.add("regrag.kafka.answers-topic", () -> TOPIC);
        r.add("regrag.kafka.dead-letter-topic", () -> DLT);
        r.add("regrag.kafka.stats-group", () -> "regrag-java-it-" + RUN);
        r.add("regrag.redis.key-prefix", () -> PREFIX);
    }

    @BeforeAll
    static void cleanTables() throws Exception {
        // Only this service's own tables in its own database; documents and chunks are rebuilt at startup.
        String url = System.getenv("DATABASE_URL");
        java.net.URI u = java.net.URI.create(url);
        String[] user = u.getUserInfo().split(":", 2);
        try (var c = java.sql.DriverManager.getConnection(
                "jdbc:postgresql://" + u.getHost() + ":" + (u.getPort() > 0 ? u.getPort() : 5432) + u.getPath(),
                user[0], user.length > 1 ? user[1] : "")) {
            boolean exists;
            try (var rs = c.getMetaData().getTables(null, null, "outbox", null)) {
                exists = rs.next();
            }
            if (exists) {
                c.createStatement().execute("TRUNCATE audit_log, outbox, processed_events, doc_answer_stats, "
                        + "refusal_stats");
            }
        }
    }

    @AfterAll
    static void dropRunTopics() {
        // The run's own topics only; Redis keys under the run prefix expire with their TTLs.
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                System.getenv("KAFKA_BOOTSTRAP_SERVERS")))) {
            admin.deleteTopics(List.of(TOPIC, DLT)).all().get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            // best effort: a leftover test topic does no harm
        }
    }

    @Autowired
    MockMvc mvc;

    @Autowired
    ObjectMapper json;

    @Autowired
    JdbcTemplate jdbc;

    @Autowired
    TransactionTemplate tx;

    @Autowired
    StringRedisTemplate redis;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    RagEngine engine;

    @Autowired
    AnswerCache answerCache;

    private JsonNode ask(String question) throws Exception {
        String body = json.writeValueAsString(Map.of("question", question));
        return json.readTree(mvc.perform(post("/v1/ask").contentType(MediaType.APPLICATION_JSON).content(body)
                .header("X-Request-Id", "it-" + RUN + "-same-id")).andExpect(status().isOk()).andReturn().getResponse()
                .getContentAsString());
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(200);
        }
        throw new AssertionError("timed out waiting for " + what);
    }

    @Test
    void readinessReportsEveryStore() throws Exception {
        mvc.perform(get("/readyz")).andExpect(status().isOk()).andExpect(jsonPath("$.index").value("postgres"))
                .andExpect(jsonPath("$.postgres").value("ok")).andExpect(jsonPath("$.redis").value("ok"))
                .andExpect(jsonPath("$.audit_store").value("postgres"))
                .andExpect(jsonPath("$.answer_cache").value("redis"));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM chunks", Long.class)).isEqualTo(71);
        assertThat(jdbc.queryForObject("SELECT extversion FROM pg_extension WHERE extname = 'vector'",
                String.class)).isNotBlank();
    }

    @Test
    void sqlRankingFindsTheRightSectionsAndRespectsAsOf() {
        assertThat(engine.index()).isInstanceOf(ChunkIndex.class);
        assertThat(engine.index().name()).isEqualTo("postgres");
        for (RetrievalMode mode : RetrievalMode.values()) {
            List<String> top = engine.search("How often are high risk customers reviewed?", mode, 5, null).stream()
                    .map(r -> r.chunk().chunkId()).toList();
            assertThat(top).as(mode.wire()).contains("kyc-cdd-policy:3.1:3.2:1");
        }
        List<RankedChunk> old = engine.search("How long are recordings of customer calls kept?",
                RetrievalMode.HYBRID, 10, LocalDate.of(2023, 1, 1));
        assertThat(old).isNotEmpty().noneMatch(r -> r.chunk().chunkId().startsWith("data-retention-policy:2.0"));
    }

    @Test
    void askIsAuditedPublishedThroughTheOutboxAndCountedOnce() throws Exception {
        JsonNode first = ask("What makes an incident severity 1?");
        String id = first.path("request_id").asText();
        assertThat(first.path("refused").asBoolean()).isFalse();
        assertThat(first.path("cached").asBoolean()).isFalse();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM audit_log WHERE request_id = ?", Long.class, id))
                .isEqualTo(1);
        await("outbox row published", () -> jdbc.queryForObject(
                "SELECT count(*) FROM outbox WHERE event_key = ? AND topic = ? AND published_at IS NOT NULL",
                Long.class, id, TOPIC) == 1);
        await("event consumed", () -> jdbc.queryForObject(
                "SELECT count(*) FROM processed_events WHERE event_id = ?", Long.class, id) == 1);
        Long cited = jdbc.queryForObject("SELECT coalesce(sum(cited), 0) FROM doc_answer_stats WHERE doc_id = ?",
                Long.class, first.path("citations").get(0).path("doc_id").asText());
        assertThat(cited).isEqualTo(1);

        // the same question again, with the same X-Request-Id, is served from Redis and still audited under its own id
        JsonNode second = ask("what makes an incident  severity 1?");
        assertThat(second.path("cached").asBoolean()).isTrue();
        assertThat(second.path("request_id").asText()).isNotEqualTo(id);
        assertThat(jdbc.queryForObject("SELECT cached FROM audit_log WHERE request_id = ?", Boolean.class,
                second.path("request_id").asText())).isTrue();
        assertThat(redis.keys(PREFIX + "ans:*")).isNotEmpty();

        // redelivery of an already applied event changes nothing
        String payload = jdbc.queryForObject("SELECT payload::text FROM outbox WHERE event_key = ?", String.class,
                id);
        assertThat(new JdbcStatsStore(jdbc, tx).apply(id, json.readTree(payload))).isFalse();
    }

    @Test
    void refusalsAreCountedByReasonAndPersonalDataNeverReachesTheTables() throws Exception {
        JsonNode r = ask("Please refund the customer with IBAN GB82 WEST 1234 5698 7654 32");
        String id = r.path("request_id").asText();
        assertThat(r.path("refusal_reason").asText()).isEqualTo("PII_DETECTED");
        String stored = jdbc.queryForObject("SELECT question FROM audit_log WHERE request_id = ?", String.class, id);
        assertThat(stored).doesNotContain("WEST").contains("[REDACTED:IBAN]");
        await("refusal counted", () -> jdbc.queryForObject(
                "SELECT coalesce(sum(total), 0) FROM refusal_stats WHERE reason = 'PII_DETECTED'", Long.class) >= 1);
        String payload = jdbc.queryForObject("SELECT payload::text FROM outbox WHERE event_key = ?", String.class,
                id);
        assertThat(payload).doesNotContain("WEST").doesNotContain("refund");
    }

    @Test
    void poisonMessagesGoToTheDeadLetterTopic() throws Exception {
        kafka.send(TOPIC, "poison-" + RUN, "{\"event_id\":\"broken\"}").get(10, TimeUnit.SECONDS);
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, System.getenv("KAFKA_BOOTSTRAP_SERVERS"));
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "regrag-java-it-dlt-" + RUN);
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p, new StringDeserializer(),
                new StringDeserializer())) {
            consumer.subscribe(List.of(DLT));
            ConsumerRecord<String, String> found = null;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
            while (found == null && System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> rec : consumer.poll(Duration.ofMillis(500))) {
                    if (("poison-" + RUN).equals(rec.key())) {
                        found = rec;
                    }
                }
            }
            assertThat(found).as("poison record on " + DLT).isNotNull();
            assertThat(found.value()).isEqualTo("{\"event_id\":\"broken\"}");
            assertThat(found.headers().lastHeader("kafka_dlt-exception-message")).isNotNull();
        }
        assertThat(jdbc.queryForObject("SELECT count(*) FROM processed_events WHERE event_id = 'broken'",
                Long.class)).isZero();
    }

    /** Both fit the answers topic, but not the dead-letter topic: one compressed, one with an error text per item. */
    @Test
    void poisonMessagesTooLargeForTheDeadLetterTopicDoNotBlockThePartition() throws Exception {
        Map<String, String> poison = Map.of("big-" + RUN, "{\"event_id\":\"" + "x".repeat(1_500_000) + "\"}",
                "many-" + RUN, "{\"event_id\":\"many\",\"retrieved\":[" + "{},".repeat(20_000) + "{}]}");
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, System.getenv("KAFKA_BOOTSTRAP_SERVERS"));
        p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "gzip");
        p.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, 3_000_000);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p, new StringSerializer(),
                new StringSerializer())) {
            for (Map.Entry<String, String> e : poison.entrySet()) {
                producer.send(new ProducerRecord<>(TOPIC, 0, e.getKey(), e.getValue())).get(10, TimeUnit.SECONDS);
            }
        }
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "regrag-java-it-big-" + RUN);
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        Map<String, ConsumerRecord<String, String>> found = new HashMap<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p, new StringDeserializer(),
                new StringDeserializer())) {
            consumer.subscribe(List.of(DLT));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (found.size() < 2 && System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> rec : consumer.poll(Duration.ofMillis(500))) {
                    if (poison.containsKey(rec.key())) {
                        found.put(rec.key(), rec);
                    }
                }
            }
        }
        assertThat(found.keySet()).isEqualTo(poison.keySet());
        // the value is left out, and the headers say where the record is
        assertThat(found.get("big-" + RUN).value()).isNull();
        assertThat(found.get("big-" + RUN).headers().lastHeader("regrag-value-omitted")).isNotNull();
        assertThat(found.get("big-" + RUN).headers().lastHeader("kafka_dlt-original-offset")).isNotNull();
        assertThat(found.get("many-" + RUN).value()).isEqualTo(poison.get("many-" + RUN));
    }

    @Test
    void redisEmbeddingCacheAndRateLimiterRoundTrip() {
        String prefix = PREFIX + "unit:";
        EmbeddingCache cache = new RedisEmbeddingCache(redis, prefix, Duration.ofMinutes(1));
        float[] v = {0.25f, -0.5f, 1f};
        cache.put("k1", v);
        assertThat(cache.get("k1")).containsExactly(v);
        assertThat(cache.get("missing")).isNull();
        RedisRateLimiter limiter = new RedisRateLimiter(redis, prefix, 2,
                Clock.fixed(Instant.now(), ZoneOffset.UTC)); // a new minute would open a new window
        assertThat(limiter.allow("client")).isTrue();
        assertThat(limiter.allow("client")).isTrue();
        assertThat(limiter.allow("client")).isFalse();
        assertThat(limiter.allow("other")).isTrue();
    }

    @Test
    void redisOutageFailsOpen() {
        LettuceConnectionFactory dead = new LettuceConnectionFactory(new RedisStandaloneConfiguration("127.0.0.1",
                1));
        dead.afterPropertiesSet();
        try {
            StringRedisTemplate t = new StringRedisTemplate(dead);
            RedisAnswerCache cache = new RedisAnswerCache(t, PREFIX, Duration.ofMinutes(1));
            cache.put("k", "v");
            assertThat(cache.get("k")).isEmpty();
            assertThat(new RedisRateLimiter(t, PREFIX, 1, Clock.systemUTC()).allow("c")).isTrue();
            assertThat(new RedisEmbeddingCache(t, PREFIX, Duration.ofMinutes(1)).get("k")).isNull();
        } finally {
            dead.destroy();
        }
        assertThat(new ExtractiveGenerator().standIn()).isTrue();
        assertThat(answerCache.name()).isEqualTo("redis");
    }
}
