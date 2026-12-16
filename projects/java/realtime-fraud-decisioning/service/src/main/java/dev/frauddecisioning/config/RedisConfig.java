package dev.frauddecisioning.config;

import dev.frauddecisioning.features.FeatureStore;
import dev.frauddecisioning.features.RedisFeatureStore;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;

/** Swaps the in-memory feature store for Redis when the {@code redis} profile is active. */
@Configuration(proxyBeanMethods = false)
@Profile("redis")
public class RedisConfig {

    @Bean
    FeatureStore redisFeatureStore(StringRedisTemplate redis) {
        return new RedisFeatureStore(redis);
    }
}
