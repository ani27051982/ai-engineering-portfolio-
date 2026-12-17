package dev.akdubey.llmgateway.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmgateway.cache.RedisResponseCache;
import dev.akdubey.llmgateway.tenant.RedisRateLimiter;
import dev.akdubey.llmgateway.tenant.RedisTokenBudget;
import dev.akdubey.llmgateway.usage.JdbcUsageReader;
import dev.akdubey.llmgateway.usage.PipelineStatus;
import java.time.Clock;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;

/** Redis for state shared by replicas: rate limits, token budgets and the response cache.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration
@Profile(StoreProfiles.REDIS)
public class RedisConfiguration {

    @Bean
    RedisRateLimiter redisRateLimiter(StringRedisTemplate redis, RedisStoreProperties props) {
        return new RedisRateLimiter(redis, props.keyPrefix());
    }

    @Bean
    RedisTokenBudget redisTokenBudget(StringRedisTemplate redis, RedisStoreProperties props, Clock clock,
                                      ObjectProvider<JdbcUsageReader> usageReader) {
        RedisTokenBudget.Seed seed = (tenantId, period) -> {
            JdbcUsageReader reader = usageReader.getIfAvailable();
            return reader != null ? reader.tokensUsed(tenantId, period) : 0L;
        };
        return new RedisTokenBudget(redis, props.keyPrefix(), clock, seed);
    }

    @Bean
    RedisResponseCache redisResponseCache(StringRedisTemplate redis, ObjectMapper json, RedisStoreProperties props,
                                          GatewayProperties gateway) {
        return new RedisResponseCache(redis, json, props.keyPrefix(), gateway.cache().ttl());
    }

    /** Degradation counters in {@code GET /v1/admin/pipeline}. */
    @Bean
    PipelineStatus.Section redisStatus(RedisRateLimiter limiter, RedisTokenBudget budget, RedisResponseCache cache,
                                       RedisStoreProperties props) {
        return new PipelineStatus.Section() {
            @Override
            public String name() {
                return "redis";
            }

            @Override
            public Map<String, Object> get() {
                return Map.of("keyPrefix", props.keyPrefix(), "rateLimiterFallbacks", limiter.fallbacks(),
                        "budgetFailures", budget.failures(), "cacheErrors", cache.errors());
            }
        };
    }
}
