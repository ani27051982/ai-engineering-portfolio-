package dev.akdubey.ledger.idempotency;

import dev.akdubey.ledger.store.InMemoryTransactor;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Idempotency keys in a concurrent map. {@code compute} makes begin atomic per key; completion registers an undo
 * action with the {@link InMemoryTransactor}, so a rolled back unit of work also un-completes its key.
 *
 * @author Animesh Kumar Dubey
 */
public class InMemoryIdempotencyStore implements IdempotencyStore {

    private final ConcurrentHashMap<String, IdempotencyRecord> rows = new ConcurrentHashMap<>();
    private final InMemoryTransactor tx;

    public InMemoryIdempotencyStore(InMemoryTransactor tx) {
        this.tx = tx;
    }

    private static String id(String scope, String key) {
        return scope + "\u0000" + key;
    }

    @Override
    public Begin begin(String scope, String key, String method, String path, String requestHash, Instant now,
                       Duration ttl, Duration lockTimeout, String newToken) {
        AtomicReference<Begin> result = new AtomicReference<>();
        rows.compute(id(scope, key), (k, existing) -> {
            if (existing == null || !existing.expiresAt().isAfter(now)) {
                result.set(new Started(newToken, false));
                return new IdempotencyRecord(scope, key, method, path, requestHash,
                        IdempotencyRecord.Status.IN_PROGRESS, null, null, newToken, now, now, now.plus(ttl));
            }
            boolean stale = existing.status() == IdempotencyRecord.Status.IN_PROGRESS
                    && existing.requestHash().equals(requestHash)
                    && !existing.lockedAt().plus(lockTimeout).isAfter(now);
            if (stale) {
                result.set(new Started(newToken, true));
                return new IdempotencyRecord(scope, key, method, path, requestHash,
                        IdempotencyRecord.Status.IN_PROGRESS, null, null, newToken, existing.createdAt(), now,
                        existing.expiresAt());
            }
            result.set(new Existing(existing));
            return existing;
        });
        return result.get();
    }

    @Override
    public boolean complete(String scope, String key, String lockToken, StoredResponse response, Instant now) {
        String id = id(scope, key);
        IdempotencyRecord before = rows.get(id);
        if (before == null || before.status() != IdempotencyRecord.Status.IN_PROGRESS
                || !before.lockToken().equals(lockToken)) {
            return false;
        }
        IdempotencyRecord done = new IdempotencyRecord(before.scope(), before.key(), before.method(), before.path(),
                before.requestHash(), IdempotencyRecord.Status.COMPLETED, response.status(), response.body(),
                lockToken, before.createdAt(), before.lockedAt(), before.expiresAt());
        if (!rows.replace(id, before, done)) {
            return false;
        }
        tx.onRollback(() -> rows.replace(id, done, before));
        return true;
    }

    @Override
    public void release(String scope, String key, String lockToken) {
        rows.computeIfPresent(id(scope, key), (k, r) ->
                r.status() == IdempotencyRecord.Status.IN_PROGRESS && r.lockToken().equals(lockToken) ? null : r);
    }

    @Override
    public int purgeExpired(Instant now) {
        int before = rows.size();
        rows.values().removeIf(r -> !r.expiresAt().isAfter(now));
        return before - rows.size();
    }

    /** Test hook: how many keys are stored. */
    public int size() {
        return rows.size();
    }
}
