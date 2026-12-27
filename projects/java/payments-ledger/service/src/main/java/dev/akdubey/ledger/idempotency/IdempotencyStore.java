package dev.akdubey.ledger.idempotency;

import java.time.Duration;
import java.time.Instant;

/**
 * Durable idempotency keys. Postgres in production ({@link JdbcIdempotencyStore}), a map in memory otherwise.
 * {@link #begin} is atomic on its own (the primary key decides races); {@link #complete} runs inside the caller's
 * transaction, so the stored response commits together with the business write it describes.
 *
 * @author Animesh Kumar Dubey
 */
public interface IdempotencyStore {

    /** What {@link #begin} found. */
    sealed interface Begin permits Started, Existing {
    }

    /**
     * This request owns the key now; {@code tookOver} when it replaced a stale IN_PROGRESS row. A takeover keeps the
     * {@code expiresAt} of the first request.
     */
    record Started(String lockToken, boolean tookOver, Instant expiresAt) implements Begin {
    }

    /** The key exists (and was not taken over): completed, or in progress by another request. */
    record Existing(IdempotencyRecord record) implements Begin {
    }

    /**
     * Inserts an IN_PROGRESS row, or reports the live row that is there. An expired row is replaced. An
     * IN_PROGRESS row with the same request hash whose lock is older than {@code lockTimeout} is taken over with a
     * new fencing token (crash recovery).
     */
    Begin begin(String scope, String key, String method, String path, String requestHash, Instant now,
                Duration ttl, Duration lockTimeout, String newToken);

    /**
     * Moves the lock time of a running request to {@code now}, in a transaction of its own, so nobody takes the key
     * over while it works.
     *
     * @return false when {@code lockToken} no longer owns an IN_PROGRESS row
     */
    boolean renew(String scope, String key, String lockToken, Instant now);

    /**
     * Stores the response and marks the key COMPLETED, but only while {@code lockToken} still owns it.
     *
     * @return false when the key was taken over (the caller must roll back)
     */
    boolean complete(String scope, String key, String lockToken, StoredResponse response, Instant now);

    /** Deletes an IN_PROGRESS row owned by {@code lockToken}, so a request that failed with 5xx can be retried. */
    void release(String scope, String key, String lockToken);

    /** Deletes expired keys; returns how many. */
    int purgeExpired(Instant now);
}
