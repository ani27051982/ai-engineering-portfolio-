package dev.akdubey.llmobs.config;

import dev.akdubey.llmobs.alerts.AlertLock;
import dev.akdubey.llmobs.evals.JudgeCache;
import dev.akdubey.llmobs.evals.RedisJudgeCache;
import dev.akdubey.llmobs.ingest.RateLimiter;
import dev.akdubey.llmobs.ingest.RedisRateLimiter;
import java.time.Duration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Redis-backed shared state, active with the {@code redis} profile (REDIS_URL): the ingest rate limit per API key,
 * the judge verdict cache and the alert dedup locks.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
@Profile(StoreProfiles.REDIS)
public class RedisConfiguration {

    @Bean
    RateLimiter redisRateLimiter(StringRedisTemplate redis, LlmobsProperties p) {
        return new RedisRateLimiter(redis, p.redisKeyPrefix(), p.ingestRatePerSecond(), p.ingestBurst());
    }

    @Bean
    JudgeCache redisJudgeCache(StringRedisTemplate redis, LlmobsProperties p) {
        return new RedisJudgeCache(redis, p.redisKeyPrefix(), p.judgeCacheTtl());
    }

    @Bean
    AlertLock redisAlertLock(StringRedisTemplate redis, LlmobsProperties p) {
        return AlertLock.redis(redis, p.redisKeyPrefix(), Duration.ofDays(1));
    }
}
