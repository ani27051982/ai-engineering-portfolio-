package dev.akdubey.ledger.idempotency;

import java.time.Duration;
import java.util.Optional;

/**
 * Fast path for replays: completed responses cached in Redis, so a retry storm does not reach Postgres. Only a
 * cache; Postgres stays the source of truth, and every failure here is treated as a miss.
 *
 * @author Animesh Kumar Dubey
 */
public interface IdempotencyCache {

    /** A cached completed response and the hash of the request that produced it. */
    record Cached(String method, String path, String requestHash, StoredResponse response) {
    }

    Optional<Cached> get(String scope, String key);

    void put(String scope, String key, Cached value, Duration ttl);

    /** No cache: in-memory mode, or Redis not configured. */
    IdempotencyCache NONE = new IdempotencyCache() {
        @Override
        public Optional<Cached> get(String scope, String key) {
            return Optional.empty();
        }

        @Override
        public void put(String scope, String key, Cached value, Duration ttl) {
        }
    };

    /** Name used in metrics and logs. */
    default String source() {
        return "redis";
    }
}
