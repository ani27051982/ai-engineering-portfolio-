package dev.akdubey.llmgateway.tenant;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

/**
 * Token bucket per tenant in Redis ({@code redis/token_bucket.lua}), so the per-minute quota is
 * shared by all replicas instead of being multiplied by their number. The key carries the tenant
 * id in braces, a Redis Cluster hash tag, so one tenant's keys share a slot.
 *
 * <p>If Redis fails or times out, the request is checked against this instance's own
 * {@link LocalRateLimiter} instead: the limit becomes per replica, but stays bounded.
 *
 * @author Animesh Kumar Dubey
 */
public class RedisRateLimiter implements RateLimiter {

    private static final Logger log = LoggerFactory.getLogger(RedisRateLimiter.class);

    @SuppressWarnings("rawtypes")
    private static final RedisScript<List> SCRIPT =
            RedisScript.of(new ClassPathResource("redis/token_bucket.lua"), List.class);

    private final StringRedisTemplate redis;
    private final String keyPrefix;
    private final LocalRateLimiter fallback = new LocalRateLimiter();
    private final AtomicLong fallbacks = new AtomicLong();

    public RedisRateLimiter(StringRedisTemplate redis, String keyPrefix) {
        this.redis = redis;
        this.keyPrefix = keyPrefix;
    }

    public String key(String tenantId) {
        return keyPrefix + "rl:{" + tenantId + "}";
    }

    @Override
    public long tryAcquire(Tenant tenant) {
        try {
            List<?> result = redis.execute(SCRIPT, List.of(key(tenant.id())),
                    Integer.toString(tenant.requestsPerMinute()),
                    Double.toString(tenant.requestsPerMinute() / 60_000.0));
            long allowed = ((Number) result.get(0)).longValue();
            long waitMs = ((Number) result.get(1)).longValue();
            return allowed == 1 ? 0 : Math.max(1, (waitMs + 999) / 1000);
        } catch (RuntimeException e) {
            if (fallbacks.incrementAndGet() % 100 == 1) {
                log.warn("Redis rate limiter unavailable, using the local bucket ({} fallbacks): {}",
                        fallbacks.get(), e.toString());
            }
            return fallback.tryAcquire(tenant);
        }
    }

    public long fallbacks() {
        return fallbacks.get();
    }
}
