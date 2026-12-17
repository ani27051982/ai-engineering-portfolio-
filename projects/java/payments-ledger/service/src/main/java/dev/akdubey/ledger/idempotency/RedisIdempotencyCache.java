package dev.akdubey.ledger.idempotency;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Completed idempotent responses in Redis under {@code <prefix>idem:<scope>:<key>} with the key's remaining TTL.
 * Written after the database transaction commits, read before the database is asked. A Redis outage only costs
 * the fast path: errors are logged and treated as a miss.
 *
 * @author Animesh Kumar Dubey
 */
public class RedisIdempotencyCache implements IdempotencyCache {

    private static final Logger log = LoggerFactory.getLogger(RedisIdempotencyCache.class);

    private final StringRedisTemplate redis;
    private final ObjectMapper mapper;
    private final String prefix;

    public RedisIdempotencyCache(StringRedisTemplate redis, ObjectMapper mapper, String prefix) {
        this.redis = redis;
        this.mapper = mapper;
        this.prefix = prefix;
    }

    String redisKey(String scope, String key) {
        return prefix + "idem:" + scope + ":" + key;
    }

    @Override
    public Optional<Cached> get(String scope, String key) {
        try {
            String json = redis.opsForValue().get(redisKey(scope, key));
            return json == null ? Optional.empty() : Optional.of(mapper.readValue(json, Cached.class));
        } catch (RuntimeException | JsonProcessingException e) {
            log.warn("Idempotency cache read failed, using Postgres: {}", e.toString());
            return Optional.empty();
        }
    }

    @Override
    public void put(String scope, String key, Cached value, Duration ttl) {
        try {
            redis.opsForValue().set(redisKey(scope, key), mapper.writeValueAsString(value), ttl);
        } catch (RuntimeException | JsonProcessingException e) {
            log.warn("Idempotency cache write failed: {}", e.toString());
        }
    }
}
