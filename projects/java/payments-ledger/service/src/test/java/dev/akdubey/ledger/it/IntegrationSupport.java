package dev.akdubey.ledger.it;

import com.zaxxer.hikari.HikariDataSource;
import dev.akdubey.ledger.config.PlatformEnvironmentPostProcessor;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.flywaydb.core.Flyway;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Helpers for the tests tagged "integration". Every run isolates itself inside the ledger's own resources: a
 * Postgres schema it_<run> in the ledger_java database, a Redis key prefix ledger-java:it-<run>: in database 10,
 * and Kafka topics and consumer groups under the prefix it-<run>-ledger-java; all are removed afterwards.
 * Every wait has a timeout, so a missing service fails the test instead of hanging it.
 *
 * @author Animesh Kumar Dubey
 */
public final class IntegrationSupport {

    public static final Duration WAIT = Duration.ofSeconds(30);

    private IntegrationSupport() {
    }

    public static String runId() {
        return UUID.randomUUID().toString().substring(0, 8).toLowerCase(Locale.ROOT);
    }

    // --- Postgres ---

    /** JDBC properties for DATABASE_URL with the connection's search_path set to {@code schema}. */
    public static Map<String, Object> jdbcProperties(String schema) {
        Map<String, Object> props = new java.util.LinkedHashMap<>(
                PlatformEnvironmentPostProcessor.datasourceProperties(System.getenv("DATABASE_URL")));
        String url = (String) props.get("spring.datasource.url");
        props.put("spring.datasource.url", url + (url.contains("?") ? "&" : "?") + "currentSchema=" + schema);
        return props;
    }

    public static HikariDataSource dataSource(String schema) {
        Map<String, Object> props = jdbcProperties(schema);
        HikariDataSource ds = new HikariDataSource();
        ds.setJdbcUrl((String) props.get("spring.datasource.url"));
        ds.setUsername((String) props.get("spring.datasource.username"));
        ds.setPassword((String) props.get("spring.datasource.password"));
        ds.setMaximumPoolSize(8);
        ds.setConnectionTimeout(5_000);
        return ds;
    }

    /** Runs the same Flyway migrations as the service, into {@code schema} (created if missing). */
    public static void migrate(HikariDataSource ds, String schema) {
        migrate(ds, schema, "latest");
    }

    /** The migrations up to and including version {@code target}. */
    public static void migrate(HikariDataSource ds, String schema, String target) {
        Flyway.configure().dataSource(ds).schemas(schema).locations("classpath:db/migration").target(target).load()
                .migrate();
    }

    /** A transaction manager over {@code ds} for the store classes. */
    public static org.springframework.jdbc.support.JdbcTransactionManager txManager(HikariDataSource ds) {
        return new org.springframework.jdbc.support.JdbcTransactionManager(ds);
    }

    public static void dropSchema(HikariDataSource ds, String schema) {
        new JdbcTemplate(ds).execute("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
    }

    // --- Redis ---

    public static LettuceConnectionFactory redisConnectionFactory(String redisUrl) {
        URI uri = URI.create(redisUrl);
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration(uri.getHost(),
                uri.getPort() > 0 ? uri.getPort() : 6379);
        String path = uri.getPath();
        if (path != null && path.length() > 1) {
            config.setDatabase(Integer.parseInt(path.substring(1)));
        }
        LettuceConnectionFactory factory = new LettuceConnectionFactory(config);
        factory.afterPropertiesSet();
        factory.start();
        return factory;
    }

    /** Deletes every key under {@code prefix} (never FLUSHDB: the database index is shared by other tests). */
    public static long deleteKeys(StringRedisTemplate redis, String prefix) {
        List<String> keys = new ArrayList<>();
        try (Cursor<String> cursor = redis.scan(ScanOptions.scanOptions().match(prefix + "*").count(500).build())) {
            cursor.forEachRemaining(keys::add);
        }
        return keys.isEmpty() ? 0 : redis.delete(keys);
    }

    // --- Kafka ---

    public static String bootstrap() {
        return System.getenv("KAFKA_BOOTSTRAP_SERVERS");
    }

    public static Admin admin() {
        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap());
        p.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 15_000);
        p.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);
        return Admin.create(p);
    }

    public static void createTopics(Collection<String> names, int partitions) throws Exception {
        try (Admin admin = admin()) {
            admin.createTopics(names.stream().map(n -> new NewTopic(n, partitions, (short) 1)).toList())
                    .all().get(20, TimeUnit.SECONDS);
        }
    }

    public static void deleteTopics(Collection<String> names) {
        try (Admin admin = admin()) {
            Set<String> existing = admin.listTopics().names().get(15, TimeUnit.SECONDS);
            List<String> mine = names.stream().filter(existing::contains).toList();
            if (!mine.isEmpty()) {
                admin.deleteTopics(mine).all().get(20, TimeUnit.SECONDS);
            }
        } catch (Exception e) {
            System.err.println("Could not delete test topics " + names + ": " + e);
        }
    }

    public static KafkaProducer<String, String> producer() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap());
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
        p.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 15_000);
        p.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return new KafkaProducer<>(p);
    }

    public static void send(String topic, String key, String value) throws Exception {
        try (KafkaProducer<String, String> producer = producer()) {
            producer.send(new ProducerRecord<>(topic, key, value)).get(15, TimeUnit.SECONDS);
        }
    }

    /**
     * Reads {@code topic} from the beginning of every partition (no consumer group) until {@code done} accepts
     * what was read so far, or the timeout passes. Returns everything read.
     */
    public static List<ConsumerRecord<String, String>> readUntil(String topic,
                                                                 Predicate<List<ConsumerRecord<String, String>>> done,
                                                                 Duration timeout) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap());
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        p.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        List<ConsumerRecord<String, String>> seen = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(p)) {
            List<PartitionInfo> partitions = consumer.partitionsFor(topic, Duration.ofSeconds(10));
            List<TopicPartition> tps = partitions.stream().map(i -> new TopicPartition(topic, i.partition())).toList();
            consumer.assign(tps);
            consumer.seekToBeginning(tps);
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline && !done.test(seen)) {
                consumer.poll(Duration.ofMillis(200)).forEach(seen::add);
            }
        }
        return seen;
    }

    public static String header(ConsumerRecord<String, String> record, String name) {
        var h = record.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), java.nio.charset.StandardCharsets.UTF_8);
    }

    public static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted while waiting for " + what);
            }
        }
        throw new AssertionError("Timed out after " + WAIT + " waiting for " + what);
    }
}
