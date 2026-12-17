package dev.akdubey.llmgateway.integration;

import static org.assertj.core.api.Assertions.assertThat;

import dev.akdubey.llmgateway.config.StoreProfiles;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Two gateway instances, like two replicas behind a load balancer, sharing one Redis. Each run
 * uses its own key prefix under {@code gw:it:}, and deletes its keys at the end (by prefix, never
 * FLUSHDB, so other users of the database index are not affected).
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "REDIS_URL", matches = ".+")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class RedisIntegrationTest {

    private final String prefix = "gw:it:" + GatewayInstance.suffix() + ":";
    private GatewayInstance a;
    private GatewayInstance b;
    private StringRedisTemplate redis;

    @BeforeAll
    void start() {
        Map<String, Object> props = redisProperties(prefix);
        a = GatewayInstance.start(List.of("test", "redis"), props);
        b = GatewayInstance.start(List.of("test", "redis"), props);
        redis = a.bean(StringRedisTemplate.class);
    }

    @AfterAll
    void stop() {
        if (redis != null) {
            List<String> keys = keys();
            if (!keys.isEmpty()) {
                redis.delete(keys);
            }
        }
        if (a != null) {
            a.close();
        }
        if (b != null) {
            b.close();
        }
    }

    static Map<String, Object> redisProperties(String prefix) {
        Map<String, Object> derived = StoreProfiles.redisProperties(System.getenv("REDIS_URL"));
        Map<String, Object> props = new LinkedHashMap<>();
        derived.forEach((k, v) -> props.put(k.replace("gateway.derived.redis.", "spring.data.redis."), v));
        props.remove("spring.data.redis.ssl");
        props.put("spring.data.redis.ssl.enabled", derived.getOrDefault("gateway.derived.redis.ssl", false));
        props.put("gateway.redis.key-prefix", prefix);
        return props;
    }

    private List<String> keys() {
        List<String> keys = new ArrayList<>();
        try (Cursor<String> c = redis.scan(ScanOptions.scanOptions().match(prefix + "*").count(500).build())) {
            c.forEachRemaining(keys::add);
        }
        return keys;
    }

    @Test
    void perMinuteQuotaIsSharedByBothInstances() {
        // "limited" allows 2 requests per minute in total, not 2 per instance.
        var first = a.chat("limited-test-key", "shared quota one");
        var second = b.chat("limited-test-key", "shared quota two");
        var third = a.chat("limited-test-key", "shared quota three");
        var fourth = b.chat("limited-test-key", "shared quota four");

        assertThat(List.of(first.status(), second.status(), third.status(), fourth.status()))
                .containsExactly(200, 200, 429, 429);
        assertThat(third.body().get("error").asText()).isEqualTo("rate_limited");
        assertThat(Long.parseLong(fourth.raw().headers().firstValue("Retry-After").orElseThrow())).isPositive();
        assertThat(redis.getExpire(prefix + "rl:{limited}")).isPositive();
    }

    @Test
    void monthlyTokenBudgetIsSharedByBothInstances() {
        // "tiny" has a 40 token budget; the first request on A uses most of it.
        var first = a.chat("tiny-test-key", "this prompt uses up most of the forty token budget in one go");
        assertThat(first.status()).isEqualTo(200);
        long used = first.body().at("/usage/totalTokens").asLong();
        assertThat(used).isGreaterThan(20);

        var second = b.chat("tiny-test-key", "and this one should be rejected");
        assertThat(second.status()).isEqualTo(429);
        assertThat(second.body().get("error").asText()).isEqualTo("token_budget_exceeded");

        Set<String> budgetKeys = Set.copyOf(keys().stream().filter(k -> k.contains("budget:{tiny}")).toList());
        assertThat(budgetKeys).hasSize(1);
        String key = budgetKeys.iterator().next();
        assertThat(Long.parseLong(redis.opsForValue().get(key))).isEqualTo(used);
        assertThat(redis.getExpire(key)).isPositive();
    }

    @Test
    void responseCachedOnOneInstanceIsServedByTheOther() {
        var miss = a.chat("beta-test-key", "Shared cache question about refunds");
        var hit = b.chat("beta-test-key", "  shared CACHE question about refunds ");
        assertThat(miss.body().get("cached").asBoolean()).isFalse();
        assertThat(hit.body().get("cached").asBoolean()).isTrue();
        assertThat(hit.body().get("content").asText()).isEqualTo(miss.body().get("content").asText());
        assertThat(hit.body().at("/usage/totalTokens").asLong()).isZero();

        List<String> entries = keys().stream().filter(k -> k.startsWith(prefix + "cache:{beta}:")).toList();
        assertThat(entries).hasSize(1);
        long ttl = redis.getExpire(entries.get(0));
        assertThat(ttl).isPositive().isLessThanOrEqualTo(300);
    }

    @Test
    void ingestOnOneInstanceInvalidatesTheCacheForBoth() {
        var before = a.chat("alpha-test-key", "What does the shared glossary say?");
        assertThat(b.chat("alpha-test-key", "What does the shared glossary say?").body().get("cached").asBoolean())
                .isTrue();

        assertThat(b.post("/v1/tenants/alpha/documents", "X-Api-Key", "alpha-test-key",
                Map.of("documentId", "glossary", "text", "Glossary: a replica is one running gateway instance."))
                .status()).isEqualTo(201);

        var after = a.chat("alpha-test-key", "What does the shared glossary say?");
        assertThat(before.body().get("cached").asBoolean()).isFalse();
        assertThat(after.body().get("cached").asBoolean()).isFalse();
        assertThat(redis.opsForValue().get(prefix + "cache-gen:{alpha}")).isEqualTo("1");
    }
}
