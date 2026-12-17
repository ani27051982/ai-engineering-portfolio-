package dev.frauddecisioning.idempotency;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * {@code SET <prefix>idem:<transactionId> <owner> NX EX <ttl>}: one round trip tells a new transaction id from
 * a repeated one across all replicas. If Redis is down or slow the guard answers UNKNOWN and the service falls
 * back to the Postgres lookup, so Redis is never needed for correctness.
 *
 * @author Animesh Kumar Dubey
 */
public class RedisIdempotencyGuard implements IdempotencyGuard {

    private static final Logger log = LoggerFactory.getLogger(RedisIdempotencyGuard.class);

    private final StringRedisTemplate redis;
    private final String prefix;
    private final Duration ttl;
    private final String owner;
    private final AtomicLong errors = new AtomicLong();

    public RedisIdempotencyGuard(StringRedisTemplate redis, String keyPrefix, Duration ttl, String owner) {
        this.redis = redis;
        this.prefix = keyPrefix + "idem:";
        this.ttl = ttl;
        this.owner = owner;
    }

    public String key(String transactionId) {
        return prefix + transactionId;
    }

    @Override
    public Claim claim(String transactionId) {
        try {
            Boolean set = redis.opsForValue().setIfAbsent(key(transactionId), owner, ttl);
            if (set == null) {
                return Claim.UNKNOWN;
            }
            return set ? Claim.NEW : Claim.SEEN;
        } catch (RuntimeException e) {
            if (errors.incrementAndGet() % 100 == 1) {
                log.warn("Redis idempotency check failed ({} so far), using the database: {}", errors.get(),
                        e.getMessage());
            }
            return Claim.UNKNOWN;
        }
    }

    @Override
    public void release(String transactionId) {
        try {
            redis.delete(key(transactionId));
        } catch (RuntimeException e) {
            log.warn("Could not release idempotency key for {}: {}", transactionId, e.getMessage());
        }
    }

    public long errorCount() {
        return errors.get();
    }
}
