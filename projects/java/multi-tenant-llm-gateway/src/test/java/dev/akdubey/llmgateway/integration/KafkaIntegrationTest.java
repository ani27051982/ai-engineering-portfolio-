package dev.akdubey.llmgateway.integration;

import static org.assertj.core.api.Assertions.assertThat;

import dev.akdubey.llmgateway.usage.UsageEvent;
import dev.akdubey.llmgateway.usage.kafka.ConsumerLagReader;
import dev.akdubey.llmgateway.usage.kafka.KafkaUsagePublisher;
import dev.akdubey.llmgateway.usage.kafka.UsageAggregationConsumer;
import dev.akdubey.llmgateway.usage.kafka.UsageHeaders;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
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
 * The full usage pipeline against a real broker and a real Postgres: the gateway publishes, the
 * gateway-billing consumer aggregates, failures go to the dead-letter topic. The topics, the
 * consumer group and the database schema are unique to the run and deleted at the end; the
 * shared broker is not reconfigured.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "KAFKA_BOOTSTRAP_SERVERS", matches = ".+")
@EnabledIfEnvironmentVariable(named = "DATABASE_URL", matches = ".+")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class KafkaIntegrationTest {

    private static final int MAX_RETRIES = 2;
    private static final Duration WAIT = Duration.ofSeconds(30);

    private final String run = GatewayInstance.suffix();
    private final String schema = "gw_it_" + run;
    private final String topic = "gateway.usage.it." + run;
    private final String dlt = topic + ".DLT";
    private final String group = "gateway-billing-it-" + run;
    private final String bootstrap = System.getenv("KAFKA_BOOTSTRAP_SERVERS");

    private GatewayInstance gateway;
    private JdbcTemplate jdbc;
    private UsageAggregationConsumer consumer;
    private KafkaProducer<String, String> producer;

    @BeforeAll
    void start() {
        Map<String, Object> props = new java.util.LinkedHashMap<>(GatewayInstance.postgresProperties(schema));
        props.put("spring.kafka.bootstrap-servers", bootstrap);
        props.put("gateway.kafka.usage-topic", topic);
        props.put("gateway.kafka.dead-letter-topic", dlt);
        props.put("gateway.kafka.billing-group", group);
        props.put("gateway.kafka.max-retries", MAX_RETRIES);
        props.put("gateway.kafka.retry-initial-interval", "100ms");
        props.put("gateway.kafka.retry-max-interval", "400ms");
        gateway = GatewayInstance.start(List.of("test", "postgres", "kafka"), props);
        jdbc = gateway.bean(JdbcTemplate.class);
        consumer = gateway.bean(UsageAggregationConsumer.class);

        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        producer = new KafkaProducer<>(p);
        // The listener containers join the group asynchronously; wait until they own partitions.
        GatewayInstance.await("partition assignment", WAIT, () -> committedOrAssigned());
    }

    @AfterAll
    void stop() throws Exception {
        if (producer != null) {
            producer.close(Duration.ofSeconds(5));
        }
        if (gateway != null) {
            gateway.close();
        }
        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        try (Admin admin = Admin.create(p)) {
            try {
                admin.deleteConsumerGroups(List.of(group)).all().get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                System.err.println("could not delete consumer group " + group + ": " + e);
            }
            admin.deleteTopics(List.of(topic, dlt)).all().get(10, TimeUnit.SECONDS);
        }
        GatewayInstance.dropSchema(schema);
    }

    private boolean committedOrAssigned() {
        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        try (Admin admin = Admin.create(p)) {
            var description = admin.describeConsumerGroups(List.of(group)).all().get(5, TimeUnit.SECONDS).get(group);
            return description.members().stream().mapToInt(m -> m.assignment().topicPartitions().size()).sum() == 3;
        } catch (Exception e) {
            return false;
        }
    }

    private static String requestId() {
        return "req_" + GatewayInstance.suffix() + "abcdef".substring(0, 6);
    }

    private static UsageEvent event(String requestId, String tenant, Instant at, long prompt, long completion) {
        return new UsageEvent(UsageEvent.SCHEMA_VERSION, requestId, at, tenant, "POST", "/v1/chat", 200, 4,
                "fast", "echo", "echo-fast", false, true, prompt, completion, prompt + completion,
                new BigDecimal("0.00001700"));
    }

    private void send(ProducerRecord<String, String> record) throws Exception {
        producer.send(record).get(10, TimeUnit.SECONDS);
    }

    private long lag() {
        Object total = gateway.bean(ConsumerLagReader.class).lag().get("totalLag");
        return total == null ? -1 : ((Number) total).longValue();
    }

    private long stat(String name) {
        return ((Number) consumer.stats().get(name)).longValue();
    }

    private List<ConsumerRecord<String, String>> readAll(String fromTopic, Predicate<ConsumerRecord<String, String>> match) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        List<ConsumerRecord<String, String>> found = new ArrayList<>();
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
            List<TopicPartition> partitions = c.partitionsFor(fromTopic).stream()
                    .map(i -> new TopicPartition(fromTopic, i.partition())).toList();
            c.assign(partitions);
            c.seekToBeginning(partitions);
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (found.isEmpty() && System.nanoTime() < deadline) {
                c.poll(Duration.ofMillis(500)).forEach(r -> {
                    if (match.test(r)) {
                        found.add(r);
                    }
                });
            }
        }
        return found;
    }

    private static String header(ConsumerRecord<String, String> r, String name) {
        Header h = r.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    @Test
    void servedRequestIsPublishedKeyedByTenantAndAggregatedInPostgres() {
        var chat = gateway.chat("alpha-test-key", "kafka end to end check");
        assertThat(chat.status()).isEqualTo(200);
        String id = chat.requestId();
        long tokens = chat.body().at("/usage/totalTokens").asLong();

        GatewayInstance.await("ledger row " + id, WAIT, () -> jdbc.queryForObject(
                "SELECT count(*) FROM usage_ledger WHERE request_id = ?", Integer.class, id) == 1);
        assertThat(jdbc.queryForObject("SELECT prompt_tokens + completion_tokens FROM usage_ledger WHERE request_id = ?",
                Long.class, id)).isEqualTo(tokens);

        var published = readAll(topic, r -> id.equals(header(r, UsageHeaders.REQUEST_ID)));
        assertThat(published).hasSize(1);
        assertThat(published.get(0).key()).isEqualTo("alpha");
        assertThat(header(published.get(0), UsageHeaders.SCHEMA_VERSION)).isEqualTo("1");

        GatewayInstance.await("billing lag 0", WAIT, () -> lag() == 0);
    }

    @Test
    void duplicateEventIsAggregatedExactlyOnce() throws Exception {
        // A fixed past day that no other test touches, so the daily row holds only this event.
        LocalDate day = LocalDate.of(2026, 1, 15);
        String id = requestId();
        UsageEvent e = event(id, "beta", day.atTime(9, 30).toInstant(ZoneOffset.UTC), 11, 6);
        ProducerRecord<String, String> record = gateway.bean(KafkaUsagePublisher.class).toRecord(e);
        long duplicatesBefore = stat("duplicates");

        send(record);
        send(new ProducerRecord<>(record.topic(), null, record.key(), record.value(), record.headers()));

        GatewayInstance.await("second delivery seen as duplicate", WAIT, () -> stat("duplicates") > duplicatesBefore);
        Map<String, Object> daily = jdbc.queryForMap(
                "SELECT requests, prompt_tokens, completion_tokens, cost_usd FROM usage_daily WHERE tenant_id = 'beta' AND usage_date = ?",
                day);
        assertThat(((Number) daily.get("requests")).longValue()).isEqualTo(1);
        assertThat(((Number) daily.get("prompt_tokens")).longValue()).isEqualTo(11);
        assertThat(((Number) daily.get("completion_tokens")).longValue()).isEqualTo(6);
        assertThat((BigDecimal) daily.get("cost_usd")).isEqualByComparingTo("0.000017");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM usage_ledger WHERE request_id = ?", Integer.class, id))
                .isEqualTo(1);
    }

    @Test
    void poisonMessageGoesToTheDeadLetterTopicAndTheNextRecordIsProcessed() throws Exception {
        long poisonBefore = stat("poison");
        ProducerRecord<String, String> poison = new ProducerRecord<>(topic, "alpha", "not json {");
        poison.headers().add(UsageHeaders.SCHEMA_VERSION, "1".getBytes(StandardCharsets.UTF_8));
        send(poison);
        // Same key, so the same partition: it is only consumed if the poison record was passed.
        String id = requestId();
        send(gateway.bean(KafkaUsagePublisher.class).toRecord(event(id, "alpha", Instant.now(), 3, 4)));

        var dead = readAll(dlt, r -> "not json {".equals(r.value()));
        assertThat(dead).hasSize(1);
        ConsumerRecord<String, String> d = dead.get(0);
        assertThat(d.key()).isEqualTo("alpha");
        assertThat(header(d, "kafka_dlt-original-topic")).isEqualTo(topic);
        assertThat(header(d, "kafka_dlt-exception-fqcn") + " " + header(d, "kafka_dlt-exception-cause-fqcn"))
                .contains("PoisonMessageException");
        assertThat(stat("poison")).isEqualTo(poisonBefore + 1);

        GatewayInstance.await("record after the poison one", WAIT, () -> jdbc.queryForObject(
                "SELECT count(*) FROM usage_ledger WHERE request_id = ?", Integer.class, id) == 1);
        GatewayInstance.await("billing lag 0", WAIT, () -> lag() == 0);
    }

    @Test
    void failingRecordIsRetriedThenDeadLetteredAndRolledBack() throws Exception {
        long failedBefore = stat("failedAttempts");
        String id = requestId();
        // "ghost" is not a tenant: the ledger's foreign key fails, so the transaction rolls back.
        send(gateway.bean(KafkaUsagePublisher.class).toRecord(event(id, "ghost", Instant.now(), 5, 5)));

        var dead = readAll(dlt, r -> id.equals(header(r, UsageHeaders.REQUEST_ID)));
        assertThat(dead).hasSize(1);
        assertThat(header(dead.get(0), "kafka_dlt-exception-fqcn") + " "
                + header(dead.get(0), "kafka_dlt-exception-cause-fqcn")).contains("DataIntegrityViolationException");
        assertThat(stat("failedAttempts") - failedBefore).isEqualTo(MAX_RETRIES + 1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM audit_records WHERE request_id = ?", Integer.class, id))
                .isZero();
        GatewayInstance.await("billing lag 0", WAIT, () -> lag() == 0);
    }

    /** More failures than a bad record gets retries (2 here): the outage is waited for, nothing is dead-lettered. */
    @Test
    void databaseOutageIsWaitedForInsteadOfDeadLetteringTheRecord() throws Exception {
        long failedBefore = stat("failedAttempts");
        String id = requestId();
        GatewayInstance.simulateOutage(jdbc, schema, id, 6);
        send(gateway.bean(KafkaUsagePublisher.class).toRecord(event(id, "limited", Instant.now(), 8, 9)));

        GatewayInstance.await("ledger row after the outage", WAIT, () -> jdbc.queryForObject(
                "SELECT count(*) FROM usage_ledger WHERE request_id = ?", Integer.class, id) == 1);
        assertThat(stat("failedAttempts") - failedBefore).isGreaterThanOrEqualTo(6);
        GatewayInstance.await("billing lag 0", WAIT, () -> lag() == 0);
        assertThat(deadLetters()).noneMatch(r -> id.equals(header(r, UsageHeaders.REQUEST_ID)));
    }

    /** Everything in the dead-letter topic now, up to its end offsets. */
    private List<ConsumerRecord<String, String>> deadLetters() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        List<ConsumerRecord<String, String>> found = new ArrayList<>();
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
            List<TopicPartition> partitions = c.partitionsFor(dlt).stream()
                    .map(i -> new TopicPartition(dlt, i.partition())).toList();
            c.assign(partitions);
            c.seekToBeginning(partitions);
            Map<TopicPartition, Long> ends = c.endOffsets(partitions);
            while (partitions.stream().anyMatch(tp -> c.position(tp) < ends.get(tp))) {
                c.poll(Duration.ofMillis(200)).forEach(found::add);
            }
        }
        return found;
    }
}
