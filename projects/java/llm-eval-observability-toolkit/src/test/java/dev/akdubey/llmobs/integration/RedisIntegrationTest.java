package dev.akdubey.llmobs.integration;

import static dev.akdubey.llmobs.support.TestSpans.batch;
import static dev.akdubey.llmobs.support.TestSpans.span;
import static org.assertj.core.api.Assertions.assertThat;

import dev.akdubey.llmobs.evals.Judge;
import dev.akdubey.llmobs.evals.JudgeCache;
import dev.akdubey.llmobs.ingest.RateLimiter;
import dev.akdubey.llmobs.ingest.RedisRateLimiter;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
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
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Two service replicas sharing Redis (database 14 locally): one ingest token bucket per API key across both,
 * and the judge cache. Every key of the run lives under its own prefix and is
 * deleted at the end.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "REDIS_URL", matches = ".+")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class RedisIntegrationTest {

    private final String prefix = "llmobs-java:it-" + AppInstance.suffix() + ":";
    private AppInstance one;
    private AppInstance two;

    @BeforeAll
    void start() {
        Map<String, Object> props = new LinkedHashMap<>(AppInstance.redisProperties());
        props.put("llmobs.redis-key-prefix", prefix);
        props.put("llmobs.api-keys", "it-key");
        props.put("llmobs.ingest-rate-per-second", 0.2);
        props.put("llmobs.ingest-burst", 3);
        one = AppInstance.start(List.of("redis"), props);
        two = AppInstance.start(List.of("redis"), props);
    }

    @AfterAll
    void stop() {
        if (one != null) {
            StringRedisTemplate redis = one.bean(StringRedisTemplate.class);
            Set<String> keys = redis.keys(prefix + "*");
            if (keys != null && !keys.isEmpty()) {
                redis.delete(keys);
            }
            one.close();
        }
        if (two != null) {
            two.close();
        }
    }

    @Test
    void replicasShareOneTokenBucketPerKey() {
        assertThat(one.bean(RateLimiter.class)).isInstanceOf(RedisRateLimiter.class);
        var body = batch(span("cccccccccccccccccccccccccccccccc", "c000000000000001", null, "s", "chain", 0, 1));
        assertThat(one.post("/v1/traces", "it-key", body).status()).isEqualTo(200);
        assertThat(two.post("/v1/traces", "it-key", body).status()).isEqualTo(200);
        assertThat(one.post("/v1/traces", "it-key", body).status()).isEqualTo(200);
        var limited = two.post("/v1/traces", "it-key", body);
        assertThat(limited.status()).isEqualTo(429);
        assertThat(Long.parseLong(limited.header("Retry-After"))).isBetween(1L, 5L);
        assertThat(one.post("/v1/traces", "wrong", body).status()).isEqualTo(401);
    }

    @Test
    void judgeCacheIsSharedAndExpires() {
        JudgeCache a = one.bean(JudgeCache.class);
        JudgeCache b = two.bean(JudgeCache.class);
        a.put("k1", new Judge.JudgeVerdict(4, "cached", false));
        assertThat(b.get("k1")).hasValueSatisfying(v -> assertThat(v.score()).isEqualTo(4));
        assertThat(b.get("missing")).isEmpty();
        StringRedisTemplate redis = one.bean(StringRedisTemplate.class);
        Long ttl = redis.getExpire(redis.keys(prefix + "*judge*").iterator().next());
        assertThat(ttl).isGreaterThan(Duration.ofDays(6).toSeconds());
    }

    @Test
    void readinessReportsRedisButDoesNotDependOnIt() {
        var up = one.get("/readyz");
        assertThat(up.status()).isEqualTo(200);
        assertThat(up.body().at("/checks/redis").asBoolean()).isTrue();
        Map<String, Object> props = new LinkedHashMap<>(AppInstance.redisProperties());
        props.put("spring.data.redis.host", "127.0.0.1");
        props.put("spring.data.redis.port", 1);
        try (AppInstance without = AppInstance.start(List.of("redis"), props)) {
            var down = without.get("/readyz");
            assertThat(down.status()).isEqualTo(200);
            assertThat(down.body().at("/checks/redis").asBoolean(true)).isFalse();
            var body = batch(span("cccccccccccccccccccccccccccccccc", "c000000000000009", null, "s", "chain", 0, 1));
            assertThat(without.post("/v1/traces", null, body).status()).isEqualTo(200);
        }
    }

    @Test
    void aRedisThatHangsCostsOneRequestNotEveryOne() throws Exception {
        // Accepts connections (the kernel's backlog) and never answers.
        try (ServerSocket silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            Map<String, Object> props = new LinkedHashMap<>(AppInstance.redisProperties());
            props.put("spring.data.redis.host", "127.0.0.1");
            props.put("spring.data.redis.port", silent.getLocalPort());
            try (AppInstance app = AppInstance.start(List.of("redis"), props)) {
                var body = batch(span("c".repeat(32), "c000000000000009", null, "s", "chain", 0, 1));
                assertThat(app.post("/v1/traces", null, body).status()).isEqualTo(200);
                long start = System.nanoTime();
                for (int i = 0; i < 10; i++) {
                    assertThat(app.post("/v1/traces", null, body).status()).isEqualTo(200);
                }
                assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(2));
                assertThat(app.get("/readyz").status()).isEqualTo(200);
            }
        }
    }
}
