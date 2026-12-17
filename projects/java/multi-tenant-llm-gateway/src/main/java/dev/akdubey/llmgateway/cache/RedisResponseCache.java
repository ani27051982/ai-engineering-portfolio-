package dev.akdubey.llmgateway.cache;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmgateway.api.dto.ChatResponse;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Response cache shared by all replicas. Entries are JSON strings written with {@code SET ... EX}
 * so Redis expires them after the configured TTL.
 *
 * <p>Explicit invalidation per tenant without scanning: every entry key contains the tenant's
 * cache generation ({@code cache-gen:{tenant}}). Ingesting a document increments the generation,
 * so the old entries are never read again and expire on their own.
 *
 * <p>Any Redis error is treated as a miss (read) or ignored (write): the cache is an optimisation.
 *
 * @author Animesh Kumar Dubey
 */
public class RedisResponseCache implements ResponseCache {

    private static final Logger log = LoggerFactory.getLogger(RedisResponseCache.class);

    private final StringRedisTemplate redis;
    private final ObjectMapper json;
    private final String keyPrefix;
    private final Duration ttl;
    private final AtomicLong errors = new AtomicLong();

    public RedisResponseCache(StringRedisTemplate redis, ObjectMapper json, String keyPrefix, Duration ttl) {
        this.redis = redis;
        this.json = json;
        this.keyPrefix = keyPrefix;
        this.ttl = ttl;
    }

    public String generationKey(String tenantId) {
        return keyPrefix + "cache-gen:{" + tenantId + "}";
    }

    public String entryKey(CacheKey key, String generation) {
        return keyPrefix + "cache:{" + key.tenantId() + "}:" + generation + ":" + key.model() + ":" + key.promptDigest();
    }

    @Override
    public Optional<ChatResponse> get(CacheKey key) {
        try {
            String value = redis.opsForValue().get(entryKey(key, generation(key.tenantId())));
            return value == null ? Optional.empty() : Optional.of(json.readValue(value, ChatResponse.class));
        } catch (Exception e) {
            failed("get", e);
            return Optional.empty();
        }
    }

    @Override
    public void put(CacheKey key, ChatResponse response) {
        try {
            redis.opsForValue().set(entryKey(key, generation(key.tenantId())), json.writeValueAsString(response), ttl);
        } catch (Exception e) {
            failed("put", e);
        }
    }

    @Override
    public void invalidateTenant(String tenantId) {
        try {
            redis.opsForValue().increment(generationKey(tenantId));
        } catch (RuntimeException e) {
            failed("invalidate", e);
        }
    }

    public long errors() {
        return errors.get();
    }

    private String generation(String tenantId) {
        String g = redis.opsForValue().get(generationKey(tenantId));
        return g != null ? g : "0";
    }

    private void failed(String op, Exception e) {
        if (errors.incrementAndGet() % 100 == 1) {
            log.warn("Redis cache {} failed, treating as miss ({} errors): {}", op, errors.get(), e.toString());
        }
    }
}
