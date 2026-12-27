package dev.akdubey.llmgateway.cache;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmgateway.api.dto.ChatResponse;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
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
 * so the old entries are never read again and expire on their own. If that increment fails, this
 * instance remembers it and does not use the tenant's cache until it has succeeded.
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
    /**
     * Tenants whose generation still has to be incremented, with the number of failed increments. No lock is
     * held during a Redis call; requests that make up for the same failure at once only skip a generation.
     */
    private final Map<String, Long> pendingInvalidations = new ConcurrentHashMap<>();

    public RedisResponseCache(StringRedisTemplate redis, ObjectMapper json, String keyPrefix, Duration ttl) {
        this.redis = redis;
        this.json = json;
        this.keyPrefix = keyPrefix;
        this.ttl = ttl;
    }

    public String generationKey(String tenantId) {
        return keyPrefix + "cache-gen:{" + tenantId + "}";
    }

    public String entryKey(CacheKey key) {
        return keyPrefix + "cache:{" + key.tenantId() + "}:" + key.generation() + ":" + key.model() + ":"
                + key.promptDigest();
    }

    @Override
    public CacheKey current(CacheKey key) {
        try {
            retryInvalidation(key.tenantId());
            String generation = redis.opsForValue().get(generationKey(key.tenantId()));
            return key.withGeneration(generation != null ? generation : "0");
        } catch (RuntimeException e) {
            failed("generation", e);
            return key.withGeneration(null);
        }
    }

    @Override
    public Optional<ChatResponse> get(CacheKey key) {
        if (key.generation() == null) {
            return Optional.empty();
        }
        try {
            String value = redis.opsForValue().get(entryKey(key));
            return value == null ? Optional.empty() : Optional.of(json.readValue(value, ChatResponse.class));
        } catch (Exception e) {
            failed("get", e);
            return Optional.empty();
        }
    }

    @Override
    public void put(CacheKey key, ChatResponse response) {
        if (key.generation() == null) {
            return;
        }
        try {
            redis.opsForValue().set(entryKey(key), json.writeValueAsString(response), ttl);
        } catch (Exception e) {
            failed("put", e);
        }
    }

    @Override
    public void invalidateTenant(String tenantId) {
        try {
            redis.opsForValue().increment(generationKey(tenantId));
        } catch (RuntimeException e) {
            pendingInvalidations.merge(tenantId, 1L, Long::sum);
            failed("invalidate", e);
        }
    }

    private void retryInvalidation(String tenantId) {
        Long failures = pendingInvalidations.get(tenantId);
        if (failures != null) {
            redis.opsForValue().increment(generationKey(tenantId));
            pendingInvalidations.remove(tenantId, failures); // stays when another one has failed meanwhile
        }
    }

    public long errors() {
        return errors.get();
    }

    private void failed(String op, Exception e) {
        if (errors.incrementAndGet() % 100 == 1) {
            log.warn("Redis cache {} failed, treating as miss ({} errors): {}", op, errors.get(), e.toString());
        }
    }
}
