package dev.akdubey.llmobs.integration;

import static dev.akdubey.llmobs.support.TestSpans.batch;
import static dev.akdubey.llmobs.support.TestSpans.span;
import static org.assertj.core.api.Assertions.assertThat;

import dev.akdubey.llmobs.alerts.AlertLock;
import dev.akdubey.llmobs.evals.Judge;
import dev.akdubey.llmobs.evals.JudgeCache;
import dev.akdubey.llmobs.ingest.RateLimiter;
import dev.akdubey.llmobs.ingest.RedisRateLimiter;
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
 * the judge cache, and the alert transition lock. Every key of the run lives under its own prefix and is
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
    void alertLockLetsOneReplicaPublish() {
        AlertLock a = one.bean(AlertLock.class);
        AlertLock b = two.bean(AlertLock.class);
        assertThat(a.tryAcquire("rule-x", "firing", "id-1")).isTrue();
        assertThat(b.tryAcquire("rule-x", "firing", "id-1")).isFalse();
        assertThat(b.tryAcquire("rule-x", "resolved", "id-1")).isTrue();
    }
}
