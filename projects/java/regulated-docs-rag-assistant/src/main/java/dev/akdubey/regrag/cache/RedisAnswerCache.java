package dev.akdubey.regrag.cache;

import java.time.Duration;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Answer cache shared by every replica. Redis being slow or down is a cache miss, never an error.
 *
 * @author Animesh Kumar Dubey
 */
public final class RedisAnswerCache implements AnswerCache {

    private static final Logger log = LoggerFactory.getLogger(RedisAnswerCache.class);

    private final StringRedisTemplate redis;
    private final String prefix;
    private final Duration ttl;

    public RedisAnswerCache(StringRedisTemplate redis, String prefix, Duration ttl) {
        this.redis = redis;
        this.prefix = prefix + "ans:";
        this.ttl = ttl;
    }

    @Override
    public Optional<String> get(String key) {
        try {
            return Optional.ofNullable(redis.opsForValue().get(prefix + key));
        } catch (RuntimeException e) {
            log.warn("redis answer cache read failed, treating as miss: {}", e.getClass().getSimpleName());
            return Optional.empty();
        }
    }

    @Override
    public void put(String key, String value) {
        try {
            redis.opsForValue().set(prefix + key, value, ttl);
        } catch (RuntimeException e) {
            log.warn("redis answer cache write failed: {}", e.getClass().getSimpleName());
        }
    }

    @Override
    public String name() {
        return "redis";
    }
}
