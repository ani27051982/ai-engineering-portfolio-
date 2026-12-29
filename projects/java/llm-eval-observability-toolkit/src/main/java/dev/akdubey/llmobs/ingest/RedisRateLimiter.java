package dev.akdubey.llmobs.ingest;

import dev.akdubey.llmobs.config.RedisPause;
import dev.akdubey.llmobs.sdk.Units;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

/**
 * Token bucket per API key in Redis ({@code redis/token_bucket.lua}), so the ingest rate is shared by all
 * collector replicas instead of being multiplied by their number. The key holds a hash of the API key, never the
 * key itself. If Redis fails or times out, the batch is checked against a local bucket instead.
 *
 * @author Animesh Kumar Dubey
 */
public final class RedisRateLimiter implements RateLimiter {

    private static final Logger log = LoggerFactory.getLogger(RedisRateLimiter.class);

    @SuppressWarnings("rawtypes")
    private static final RedisScript<List> SCRIPT =
            RedisScript.of(new ClassPathResource("redis/token_bucket.lua"), List.class);

    private final StringRedisTemplate redis;
    private final String keyPrefix;
    private final double ratePerSecond;
    private final int burst;
    private final LocalRateLimiter fallback;
    private final RedisPause pause;

    public RedisRateLimiter(StringRedisTemplate redis, String keyPrefix, double ratePerSecond, int burst,
                            RedisPause pause) {
        this.redis = redis;
        this.pause = pause;
        this.keyPrefix = keyPrefix;
        this.ratePerSecond = ratePerSecond;
        this.burst = burst;
        this.fallback = new LocalRateLimiter(ratePerSecond, burst);
    }

    public String key(String apiKey) {
        return keyPrefix + "ingest-rl:{" + Units.sha256Hex(apiKey).substring(0, 16) + "}";
    }

    @Override
    public long tryAcquire(String apiKey) {
        if (pause.active()) {
            return fallback.tryAcquire(apiKey);
        }
        try {
            List<?> result = redis.execute(SCRIPT, List.of(key(apiKey)), Integer.toString(burst),
                    Double.toString(ratePerSecond / 1000.0));
            long allowed = ((Number) result.get(0)).longValue();
            long waitMs = ((Number) result.get(1)).longValue();
            return allowed == 1 ? 0 : Math.max(1, (waitMs + 999) / 1000);
        } catch (RuntimeException e) {
            pause.failed();
            log.warn("redis rate limiter unavailable, using the local bucket error={}", e.toString());
            return fallback.tryAcquire(apiKey);
        }
    }
}
