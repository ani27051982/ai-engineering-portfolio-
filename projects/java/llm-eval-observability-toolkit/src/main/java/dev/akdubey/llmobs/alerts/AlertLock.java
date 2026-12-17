package dev.akdubey.llmobs.alerts;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Dedup lock on (fingerprint, transition, alert id): when two alert engine replicas see the same transition, only
 * the one that takes the lock records and publishes it. Local without Redis; {@code SET NX} with a TTL in Redis.
 * The store's unique (alert id, state) key is the second line of defence, so a Redis outage cannot cause a
 * duplicate event, only an extra attempt.
 *
 * @author Animesh Kumar Dubey
 */
public interface AlertLock {

    boolean tryAcquire(String fingerprint, String transition, String alertId);

    static AlertLock local() {
        Set<String> taken = ConcurrentHashMap.newKeySet();
        return (fingerprint, transition, alertId) -> taken.add(fingerprint + "|" + transition + "|" + alertId);
    }

    /** Redis lock; when Redis fails the lock is granted and the store's unique key deduplicates. */
    static AlertLock redis(StringRedisTemplate redis, String prefix, Duration ttl) {
        Logger log = LoggerFactory.getLogger(AlertLock.class);
        return (fingerprint, transition, alertId) -> {
            try {
                Boolean ok = redis.opsForValue().setIfAbsent(prefix + "alert-lock:{" + fingerprint + "}:" + transition
                        + ":" + alertId, "1", ttl);
                return Boolean.TRUE.equals(ok);
            } catch (RuntimeException e) {
                log.warn("redis alert lock unavailable fingerprint={} error={}", fingerprint, e.toString());
                return true;
            }
        };
    }
}
