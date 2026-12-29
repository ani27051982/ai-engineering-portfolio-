package dev.akdubey.llmobs.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.postgresql.Driver;
import org.postgresql.PGProperty;
import org.springframework.boot.SpringApplication;
import org.springframework.mock.env.MockEnvironment;

/**
 * Tests that DATABASE_URL, REDIS_URL and Kafka settings become Spring
 * properties and profiles.
 *
 * @author Animesh Kumar Dubey
 */
class StoreProfilesTest {

    @Test
    void databaseUrlBecomesJdbcPropertiesAndActivatesPostgres() {
        MockEnvironment env = new MockEnvironment()
                .withProperty("DATABASE_URL", "postgresql://llmobs%40app:s3cr%3At@db.internal:6543/llmobs_java?sslmode=require")
                .withProperty("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
        new StoreProfiles.Activation().postProcessEnvironment(env, new SpringApplication());

        assertThat(env.getProperty("llmobs.derived.datasource.url"))
                .isEqualTo("jdbc:postgresql://db.internal:6543/llmobs_java?sslmode=require");
        assertThat(env.getProperty("llmobs.derived.datasource.username")).isEqualTo("llmobs@app");
        assertThat(env.getProperty("llmobs.derived.datasource.password")).isEqualTo("s3cr:t");
        assertThat(env.getProperty("llmobs.derived.kafka.bootstrap-servers")).isEqualTo("kafka:9092");
        assertThat(env.getActiveProfiles()).containsExactly("postgres", "kafka");
    }

    @Test
    void redisUrlCarriesDatabaseIndexAndTls() {
        Map<String, Object> plain = StoreProfiles.redisProperties("redis://localhost:6379/1");
        assertThat(plain).containsEntry("llmobs.derived.redis.host", "localhost")
                .containsEntry("llmobs.derived.redis.port", 6379)
                .containsEntry("llmobs.derived.redis.database", 1)
                .containsEntry("llmobs.derived.redis.ssl", false)
                .doesNotContainKey("llmobs.derived.redis.password");

        Map<String, Object> tls = StoreProfiles.redisProperties("rediss://:pw@cache.internal");
        assertThat(tls).containsEntry("llmobs.derived.redis.port", 6379)
                .containsEntry("llmobs.derived.redis.database", 0)
                .containsEntry("llmobs.derived.redis.ssl", true)
                .containsEntry("llmobs.derived.redis.password", "pw");
    }

    @Test
    void autoConfigurationOfStoresThatAreOffIsExcluded() {
        MockEnvironment offline = new MockEnvironment().withProperty("spring.autoconfigure.exclude", "com.example.Other");
        new StoreProfiles.Exclusions().postProcessEnvironment(offline, new SpringApplication());
        assertThat(offline.getProperty("spring.autoconfigure.exclude").split(","))
                .contains("com.example.Other")
                .containsAll(StoreProfiles.POSTGRES_AUTO_CONFIG)
                .containsAll(StoreProfiles.REDIS_AUTO_CONFIG)
                .containsAll(StoreProfiles.KAFKA_AUTO_CONFIG);

        MockEnvironment all = new MockEnvironment();
        all.setActiveProfiles("postgres", "redis", "kafka");
        new StoreProfiles.Exclusions().postProcessEnvironment(all, new SpringApplication());
        assertThat(all.getProperty("spring.autoconfigure.exclude")).isEmpty();
    }

    /** The DATABASE_URL Terraform writes into the runtime secret, on every cloud. */
    @Test
    void terraformDatabaseUrlKeepsSslmodeAndPgJdbcReadsIt() {
        Map<String, Object> props = StoreProfiles.databaseProperties(
                "postgresql://llm_eval_observability_toolkit_app:Ab-_9xYz@llmobs-db.abc.us-east-1.rds.amazonaws.com:5432/"
                        + "llm_eval_observability_toolkit?sslmode=require");
        String jdbc = (String) props.get("llmobs.derived.datasource.url");
        assertThat(jdbc).isEqualTo("jdbc:postgresql://llmobs-db.abc.us-east-1.rds.amazonaws.com:5432/"
                + "llm_eval_observability_toolkit?sslmode=require");
        assertThat(props).containsEntry("llmobs.derived.datasource.username", "llm_eval_observability_toolkit_app")
                .containsEntry("llmobs.derived.datasource.password", "Ab-_9xYz");

        Properties parsed = Driver.parseURL(jdbc, new Properties());
        assertThat(parsed).isNotNull();
        assertThat(PGProperty.SSL_MODE.getOrDefault(parsed)).isEqualTo("require");
        assertThat(PGProperty.PG_HOST.getOrDefault(parsed)).isEqualTo("llmobs-db.abc.us-east-1.rds.amazonaws.com");
        assertThat(PGProperty.PG_DBNAME.getOrDefault(parsed)).isEqualTo("llm_eval_observability_toolkit");

        String verify = (String) StoreProfiles.databaseProperties(
                "postgresql://u:p@10.20.0.5/gw?sslmode=verify-full&sslrootcert=/etc/ssl/rds.pem")
                .get("llmobs.derived.datasource.url");
        assertThat(verify).isEqualTo("jdbc:postgresql://10.20.0.5:5432/gw?sslmode=verify-full&sslrootcert=/etc/ssl/rds.pem");
        Properties verifyParsed = Driver.parseURL(verify, new Properties());
        assertThat(PGProperty.SSL_MODE.getOrDefault(verifyParsed)).isEqualTo("verify-full");
        assertThat(PGProperty.SSL_ROOT_CERT.getOrDefault(verifyParsed)).isEqualTo("/etc/ssl/rds.pem");

        // The local URL (no sslmode) stays as it was: pgJDBC's default, prefer.
        assertThat(StoreProfiles.databaseProperties("postgresql://llmobs:llmobs-local@postgres:5432/llmobs_java"))
                .containsEntry("llmobs.derived.datasource.url", "jdbc:postgresql://postgres:5432/llmobs_java");
    }

    @Test
    void invalidDatabaseUrlsFailClearly() {
        assertThatThrownBy(() -> StoreProfiles.databaseProperties("postgresql://u:p@db:5432/gw?sslmode=required"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sslmode must be one of disable, allow, prefer, require, verify-ca, verify-full");
        assertThatThrownBy(() -> StoreProfiles.databaseProperties("mysql://u:p@db:3306/gw"))
                .hasMessageContaining("postgresql://");
    }

    @Test
    void kafkaSecurityAndRedisCaReachTheEnvironment() {
        MockEnvironment env = new MockEnvironment()
                .withProperty("REDIS_URL", "rediss://:token@10.0.0.3:6378/4")
                .withProperty("REDIS_CA_CERT", "src/test/resources/tls/test-ca.pem")
                .withProperty("KAFKA_BOOTSTRAP_SERVERS", "b-1.msk:9096,b-2.msk:9096")
                .withProperty("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
                .withProperty("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")
                .withProperty("KAFKA_SASL_USERNAME", "gw")
                .withProperty("KAFKA_SASL_PASSWORD", "pw")
                .withProperty("KAFKA_REPLICATION_FACTOR", "3")
                .withProperty("KAFKA_CREATE_TOPICS", "false");
        new StoreProfiles.Activation().postProcessEnvironment(env, new SpringApplication());

        assertThat(env.getProperty("llmobs.derived.redis.ssl")).isEqualTo("true");
        assertThat(env.getProperty("spring.data.redis.ssl.bundle")).isEqualTo(RedisTls.BUNDLE);
        assertThat(env.getProperty("spring.ssl.bundle.pem.llmobs-redis.truststore.certificate")).startsWith("file:/");
        assertThat(env.getProperty("spring.kafka.properties.security.protocol")).isEqualTo("SASL_SSL");
        assertThat(env.getProperty("spring.kafka.properties.sasl.mechanism")).isEqualTo("SCRAM-SHA-512");
        assertThat(env.getProperty("spring.kafka.properties.sasl.jaas.config")).contains("ScramLoginModule");
        assertThat(env.getActiveProfiles()).containsExactly("redis", "kafka");

        // Defaults: PLAINTEXT, nothing else.
        MockEnvironment local = new MockEnvironment().withProperty("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        new StoreProfiles.Activation().postProcessEnvironment(local, new SpringApplication());
        assertThat(local.getProperty("spring.kafka.properties.security.protocol")).isEqualTo("PLAINTEXT");
        assertThat(local.getProperty("spring.kafka.properties.sasl.jaas.config")).isNull();
        assertThat(local.getProperty("spring.data.redis.ssl.bundle")).isNull();
    }

    @Test
    void invalidKafkaOrRedisSettingsStopTheStartup() {
        assertThatThrownBy(() -> new StoreProfiles.Activation().postProcessEnvironment(new MockEnvironment()
                .withProperty("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
                .withProperty("KAFKA_SECURITY_PROTOCOL", "SASL_SSL"), new SpringApplication()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("KAFKA_SASL_MECHANISM is required");
        assertThatThrownBy(() -> new StoreProfiles.Activation().postProcessEnvironment(new MockEnvironment()
                .withProperty("KAFKA_REPLICATION_FACTOR", "three"), new SpringApplication()))
                .hasMessageContaining("KAFKA_REPLICATION_FACTOR must be a positive whole number");
        assertThatThrownBy(() -> new StoreProfiles.Activation().postProcessEnvironment(new MockEnvironment()
                .withProperty("KAFKA_CREATE_TOPICS", "yes please"), new SpringApplication()))
                .hasMessageContaining("KAFKA_CREATE_TOPICS must be true or false");
        assertThatThrownBy(() -> new StoreProfiles.Activation().postProcessEnvironment(new MockEnvironment()
                .withProperty("REDIS_URL", "redis://redis:6379/1")
                .withProperty("REDIS_CA_CERT", "src/test/resources/tls/test-ca.pem"), new SpringApplication()))
                .hasMessageContaining("REDIS_URL does not use rediss://");
    }

    @Test
    void passwordsKeepTheirPlusAndErrorsNeverShowThem() {
        assertThat(StoreProfiles.redisProperties("rediss://:ab+cd=@h.example:6380/0"))
                .containsEntry("llmobs.derived.redis.password", "ab+cd=");
        assertThat(StoreProfiles.databaseProperties("postgresql://u:a+b%2Fc@db:5432/x"))
                .containsEntry("llmobs.derived.datasource.password", "a+b/c");
        assertThatThrownBy(() -> StoreProfiles.redisProperties("rediss://:ab/cdEF=@h.example:6380"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("REDIS_URL")
                .hasMessageNotContaining("cdEF");
        assertThatThrownBy(() -> StoreProfiles.redisProperties("redis://my_redis:6379/1"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("REDIS_URL has no valid host");
        assertThatThrownBy(() -> StoreProfiles.redisProperties("redis://redis:6379/one"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("number of a database");
    }

    @Test
    void anUnknownCompressionStopsTheStartup() {
        for (String type : new String[] {"", "GZIP", "brotli"}) {
            assertThatThrownBy(() -> new StoreProfiles.Activation().postProcessEnvironment(new MockEnvironment()
                    .withProperty("KAFKA_COMPRESSION_TYPE", type), new SpringApplication())).as(type)
                    .hasMessageContaining("KAFKA_COMPRESSION_TYPE must be one of none, gzip, snappy, lz4, zstd");
        }
        new StoreProfiles.Activation().postProcessEnvironment(new MockEnvironment()
                .withProperty("KAFKA_COMPRESSION_TYPE", "gzip"), new SpringApplication());
    }
}
