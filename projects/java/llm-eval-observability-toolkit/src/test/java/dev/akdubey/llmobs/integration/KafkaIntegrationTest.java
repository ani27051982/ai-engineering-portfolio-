package dev.akdubey.llmobs.integration;

import static dev.akdubey.llmobs.support.TestSpans.batch;
import static dev.akdubey.llmobs.support.TestSpans.llm;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import dev.akdubey.llmobs.config.SharedFiles;
import dev.akdubey.llmobs.kafka.OnlineEvalsConsumer;
import dev.akdubey.llmobs.store.Store;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Predicate;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * The Kafka path against a real broker and Postgres: ingest writes the outbox, the relay publishes
 * {@code span.ingested.v1} keyed by trace id, the online-evals consumer group evaluates and stores verdicts,
 * alert transitions go to the alerts topic keyed by fingerprint, and a poison message lands on the dead-letter
 * topic with its headers. Topics (prefix {@code llmobs-java.it-<run>}), the consumer group and the schema are
 * unique to the run and deleted at the end; the shared broker is not reconfigured.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "KAFKA_BOOTSTRAP_SERVERS", matches = ".+")
@EnabledIfEnvironmentVariable(named = "DATABASE_URL", matches = ".+")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class KafkaIntegrationTest {

    private static final Duration WAIT = Duration.ofSeconds(45);
    private static final String T = "4bf92f3577b34da6a3ce929d0e0e4736";

    private final String run = AppInstance.suffix();
    private final String schema = "llmobs_it_kafka_" + run;
    private final String prefix = "llmobs-java.it-" + run;
    private final String bootstrap = System.getenv("KAFKA_BOOTSTRAP_SERVERS");
    private AppInstance app;
    private KafkaConsumer<String, String> reader;

    @BeforeAll
    void start() {
        Map<String, Object> props = new LinkedHashMap<>(AppInstance.postgresProperties(schema));
        props.put("spring.kafka.bootstrap-servers", bootstrap);
        props.put("llmobs.kafka.topic-prefix", prefix);
        props.put("llmobs.kafka.retry-backoff", "100ms");
        props.put("llmobs.kafka.relay-interval", "100ms");
        app = AppInstance.start(List.of("postgres", "kafka"), props);

        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        c.put(ConsumerConfig.GROUP_ID_CONFIG, prefix + ".it-reader");
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        reader = new KafkaConsumer<>(c);
        reader.subscribe(List.of(prefix + ".spans.v1", prefix + ".alerts.v1", prefix + ".online-evals.dlt"));
    }

    @AfterAll
    void stop() throws Exception {
        if (reader != null) {
            reader.close();
        }
        if (app != null) {
            app.close();
        }
        Properties a = new Properties();
        a.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        try (Admin admin = Admin.create(a)) {
            List<String> mine = admin.listTopics().names().get().stream().filter(t -> t.startsWith(prefix)).toList();
            admin.deleteTopics(mine).all().get();
            admin.deleteConsumerGroups(List.of(prefix + ".online-evals", prefix + ".it-reader")).all().get();
        } catch (Exception e) {
            // Best effort: a group that never committed may not exist.
        }
        AppInstance.dropSchema(schema);
    }

    private final List<ConsumerRecord<String, String>> seen = new ArrayList<>();

    private ConsumerRecord<String, String> awaitRecord(String topic, Predicate<ConsumerRecord<String, String>> match) {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            reader.poll(Duration.ofMillis(200)).forEach(seen::add);
            for (ConsumerRecord<String, String> r : seen) {
                if (r.topic().equals(topic) && match.test(r)) {
                    return r;
                }
            }
        }
        throw new AssertionError("no matching record on " + topic + " within " + WAIT);
    }

    private static String header(ConsumerRecord<String, String> r, String name) {
        Header h = r.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    @Test
    void spansFlowThroughTheOutboxToTheOnlineEvaluators() throws Exception {
        var body = batch(llm(T, "00f067aa0ba902b8", null, "support.answer", "standin-pro", 0, 900,
                "Your order BF-1 shipped. Write to me at jo.doe" + "@" + "example.org."));
        var r = app.post("/v1/traces", null, body);
        assertThat(r.status()).isEqualTo(200);
        assertThat(r.body().get("accepted").asInt()).isEqualTo(1);

        ConsumerRecord<String, String> msg = awaitRecord(prefix + ".spans.v1", x -> T.equals(x.key()));
        assertThat(header(msg, "schema-version")).isEqualTo("1");
        assertThat(header(msg, "correlation-id")).isNotBlank();
        JsonSchema ingested = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012)
                .getSchema(SharedFiles.json("schemas/span.ingested.v1.schema.json"));
        assertThat(ingested.validate(AppInstance.JSON.readTree(msg.value()))).isEmpty();

        Store store = app.bean(Store.class);
        AppInstance.await("online evaluation by the consumer group", WAIT,
                () -> !store.evalResultsForTrace(T).isEmpty());
        assertThat(store.evalResultsForTrace(T)).anySatisfy(e -> {
            assertThat(e.evaluator()).isEqualTo("pii_leak");
            assertThat(e.passed()).isFalse();
        });
        AppInstance.await("outbox drained", WAIT, () -> store.outboxPending() == 0);
        assertThat(app.bean(OnlineEvalsConsumer.class).evaluated()).isGreaterThanOrEqualTo(1);

        // The leak fires the pii-leak rule; the transition is published keyed by its fingerprint.
        Instant spanEnd = Instant.parse("2026-12-01T10:00:00.900Z");
        JsonNode eval = app.post("/v1/alerts/evaluate?at=" + spanEnd.plusSeconds(60), null, "").body();
        assertThat(eval.get("transitions").toString()).contains("pii-leak");
        ConsumerRecord<String, String> alert = awaitRecord(prefix + ".alerts.v1", x -> "pii-leak".equals(x.key()));
        JsonSchema alertSchema = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012)
                .getSchema(SharedFiles.json("schemas/alert.v1.schema.json"));
        JsonNode alertBody = AppInstance.JSON.readTree(alert.value());
        assertThat(alertSchema.validate(alertBody)).isEmpty();
        assertThat(alertBody.get("state").asText()).isEqualTo("firing");
    }

    @Test
    void poisonMessagesGoToTheDeadLetterTopic() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            ProducerRecord<String, String> bad = new ProducerRecord<>(prefix + ".spans.v1", "poison-key",
                    "{not json");
            bad.headers().add("schema-version", "1".getBytes(StandardCharsets.UTF_8));
            producer.send(bad);
            // As large as the broker takes them, so that they do not fit a second time with the error headers.
            for (String[] kv : List.of(new String[] {"large-value", "x".repeat(1_040_000)},
                    new String[] {"large-key" + "k".repeat(520_000), "x".repeat(520_000)})) {
                ProducerRecord<String, String> large = new ProducerRecord<>(prefix + ".spans.v1", 0, kv[0], kv[1]);
                large.headers().add("schema-version", "1".getBytes(StandardCharsets.UTF_8));
                producer.send(large);
            }
            ProducerRecord<String, String> header = new ProducerRecord<>(prefix + ".spans.v1", 0, "large-header", "x");
            header.headers().add("junk", new byte[1_040_000]);
            producer.send(header);
            producer.flush();
        }
        ConsumerRecord<String, String> dead = awaitRecord(prefix + ".online-evals.dlt",
                x -> "poison-key".equals(x.key()));
        assertThat(header(dead, "error")).contains("not JSON");
        assertThat(header(dead, "attempts")).isEqualTo("1");
        assertThat(header(dead, "original-topic")).isEqualTo(prefix + ".spans.v1");
        for (String key : List.of("large-value", "large-key", "large-header")) {
            dead = awaitRecord(prefix + ".online-evals.dlt", x -> x.key().startsWith(key));
            assertThat(header(dead, "truncated")).isEqualTo("true");
            assertThat(header(dead, "original-partition")).isEqualTo("0");
        }
        assertThat(app.bean(OnlineEvalsConsumer.class).poison()).isGreaterThanOrEqualTo(1);
    }

    /** Makes Postgres answer every write of a result for this trace with the given SQL state. */
    private void failWrites(JdbcTemplate jdbc, String trace, String sqlState) {
        jdbc.execute("CREATE OR REPLACE FUNCTION fail_write() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
                + "RAISE EXCEPTION 'test failure' USING ERRCODE = '" + sqlState + "'; END $$");
        jdbc.execute("CREATE OR REPLACE TRIGGER fail_write BEFORE INSERT ON eval_results FOR EACH ROW "
                + "WHEN (NEW.trace_id = '" + trace + "') EXECUTE FUNCTION fail_write()");
    }

    private void evaluatedSpan(String trace, String spanId) {
        assertThat(app.post("/v1/traces", null, batch(llm(trace, spanId, null, "extract.invoice", "standin-pro", 0, 90,
                "{}"))).status()).isEqualTo(200);
    }

    @Test
    void aDatabaseOutageIsWaitedOutAndABadRecordIsNot() throws Exception {
        JdbcTemplate jdbc = app.bean(JdbcTemplate.class);
        Store store = app.bean(Store.class);
        String waiting = "d".repeat(32);
        // 57P03 is what a server that is starting up answers. With 3 attempts 100 ms apart, 3 s is far over the limit.
        failWrites(jdbc, waiting, "57P03");
        evaluatedSpan(waiting, "d000000000000001");
        Thread.sleep(3000);
        assertThat(store.evalResultsForTrace(waiting)).isEmpty();
        jdbc.execute("DROP TRIGGER fail_write ON eval_results");
        AppInstance.await("the results after the outage", WAIT, () -> !store.evalResultsForTrace(waiting).isEmpty());
        reader.poll(Duration.ofSeconds(1)).forEach(seen::add);
        assertThat(seen).noneMatch(r -> r.topic().endsWith(".dlt") && waiting.equals(r.key()));

        // 22023: the store will never take it. Three attempts, then the dead-letter topic, and the next span goes on.
        String refused = "e".repeat(32);
        failWrites(jdbc, refused, "22023");
        evaluatedSpan(refused, "e000000000000001");
        ConsumerRecord<String, String> dead = awaitRecord(prefix + ".online-evals.dlt", x -> refused.equals(x.key()));
        jdbc.execute("DROP TRIGGER fail_write ON eval_results");
        assertThat(header(dead, "attempts")).isEqualTo("3");
        assertThat(header(dead, "original-topic")).isEqualTo(prefix + ".spans.v1");
        assertThat(header(dead, "original-partition")).matches("[0-2]");
        assertThat(header(dead, "original-offset")).matches("[0-9]+");
    }

    @Test
    void aMessageOverTheBrokersLimitDoesNotStopTheRelay() {
        JdbcTemplate jdbc = app.bean(JdbcTemplate.class);
        for (String key : List.of("before", "too-large", "after")) {
            jdbc.update("INSERT INTO outbox (topic, record_key, payload, headers, created_at) "
                            + "VALUES (?, ?, ?, '{}'::jsonb, now())", prefix + ".alerts.v1", key,
                    "too-large".equals(key) ? "x".repeat(1_100_000) : "{}");
        }
        awaitRecord(prefix + ".alerts.v1", x -> "before".equals(x.key()));
        awaitRecord(prefix + ".alerts.v1", x -> "after".equals(x.key()));
        AppInstance.await("the large message marked as failed", WAIT, () -> jdbc.queryForObject(
                "SELECT count(*) FROM outbox WHERE record_key = 'too-large' AND failed_at IS NOT NULL", Long.class) == 1);
        assertThat(jdbc.queryForObject("SELECT error FROM outbox WHERE record_key = 'too-large'", String.class))
                .contains("RecordTooLargeException");
    }
}
