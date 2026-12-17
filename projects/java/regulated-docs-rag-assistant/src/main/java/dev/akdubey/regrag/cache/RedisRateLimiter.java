package dev.akdubey.regrag.cache;

import java.time.Clock;
import java.time.Duration;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Shared fixed-window limiter: INCR on {@code prefix:rl:client:minute}, expiring after two minutes. If Redis is
 * unreachable the request is allowed (failing open keeps the service up; the limit is a courtesy, not security).
 *
 * @author Animesh Kumar Dubey
 */
public final class RedisRateLimiter implements RateLimiter {

    private final StringRedisTemplate redis;
    private final String prefix;
    private final int perMinute;
    private final Clock clock;

    public RedisRateLimiter(StringRedisTemplate redis, String prefix, int perMinute, Clock clock) {
        this.redis = redis;
        this.prefix = prefix + "rl:";
        this.perMinute = perMinute;
        this.clock = clock;
    }

    @Override
    public boolean allow(String client) {
        if (perMinute <= 0) {
            return true;
        }
        String key = prefix + client + ":" + clock.millis() / 60_000;
        try {
            Long n = redis.opsForValue().increment(key);
            if (n != null && n == 1) {
                redis.expire(key, Duration.ofMinutes(2));
            }
            return n == null || n <= perMinute;
        } catch (RuntimeException e) {
            return true;
        }
    }
}
