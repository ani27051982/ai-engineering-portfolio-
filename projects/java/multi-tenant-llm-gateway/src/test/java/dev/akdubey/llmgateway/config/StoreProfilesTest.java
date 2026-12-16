package dev.akdubey.llmgateway.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.mock.env.MockEnvironment;

class StoreProfilesTest {

    @Test
    void databaseUrlBecomesJdbcPropertiesAndActivatesPostgres() {
        MockEnvironment env = new MockEnvironment()
                .withProperty("DATABASE_URL", "postgresql://gw%40app:s3cr%3At@db.internal:6543/llm_gateway?sslmode=require")
                .withProperty("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
        new StoreProfiles.Activation().postProcessEnvironment(env, new SpringApplication());

        assertThat(env.getProperty("gateway.derived.datasource.url"))
                .isEqualTo("jdbc:postgresql://db.internal:6543/llm_gateway?sslmode=require");
        assertThat(env.getProperty("gateway.derived.datasource.username")).isEqualTo("gw@app");
        assertThat(env.getProperty("gateway.derived.datasource.password")).isEqualTo("s3cr:t");
        assertThat(env.getProperty("gateway.derived.kafka.bootstrap-servers")).isEqualTo("kafka:9092");
        assertThat(env.getActiveProfiles()).containsExactly("postgres", "kafka");
    }

    @Test
    void redisUrlCarriesDatabaseIndexAndTls() {
        Map<String, Object> plain = StoreProfiles.redisProperties("redis://localhost:6379/1");
        assertThat(plain).containsEntry("gateway.derived.redis.host", "localhost")
                .containsEntry("gateway.derived.redis.port", 6379)
                .containsEntry("gateway.derived.redis.database", 1)
                .containsEntry("gateway.derived.redis.ssl", false)
                .doesNotContainKey("gateway.derived.redis.password");

        Map<String, Object> tls = StoreProfiles.redisProperties("rediss://:pw@cache.internal");
        assertThat(tls).containsEntry("gateway.derived.redis.port", 6379)
                .containsEntry("gateway.derived.redis.database", 0)
                .containsEntry("gateway.derived.redis.ssl", true)
                .containsEntry("gateway.derived.redis.password", "pw");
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
}
