package dev.akdubey.llmobs.config;

import dev.akdubey.llmobs.evals.JudgeCache;
import dev.akdubey.llmobs.evals.RedisJudgeCache;
import dev.akdubey.llmobs.ingest.RateLimiter;
import dev.akdubey.llmobs.ingest.RedisRateLimiter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Redis-backed shared state, active with the {@code redis} profile (REDIS_URL): the ingest rate limit per API key
 * and the judge verdict cache.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
@Profile(StoreProfiles.REDIS)
public class RedisConfiguration {

    @Bean
    RedisPause redisPause() {
        return new RedisPause();
    }

    @Bean
    RateLimiter redisRateLimiter(StringRedisTemplate redis, LlmobsProperties p, RedisPause pause) {
        return new RedisRateLimiter(redis, p.redisKeyPrefix(), p.ingestRatePerSecond(), p.ingestBurst(), pause);
    }

    @Bean
    JudgeCache redisJudgeCache(StringRedisTemplate redis, LlmobsProperties p, RedisPause pause) {
        return new RedisJudgeCache(redis, p.redisKeyPrefix(), p.judgeCacheTtl(), pause);
    }
}
