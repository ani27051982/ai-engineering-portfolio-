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
                result.set(new Started(newToken, false, now.plus(ttl)));
                return new IdempotencyRecord(scope, key, method, path, requestHash,
                        IdempotencyRecord.Status.IN_PROGRESS, null, null, newToken, now, now, now.plus(ttl));
            }
            boolean stale = existing.status() == IdempotencyRecord.Status.IN_PROGRESS
                    && existing.requestHash().equals(requestHash)
                    && !existing.lockedAt().plus(lockTimeout).isAfter(now);
            if (stale) {
                result.set(new Started(newToken, true, existing.expiresAt()));
                return new IdempotencyRecord(scope, key, method, path, requestHash,
                        IdempotencyRecord.Status.IN_PROGRESS, null, null, newToken, existing.createdAt(), now,
                        existing.expiresAt());
            }
            result.set(new Existing(existing));
            return existing;
        });
        return result.get();
    }

    private static boolean owns(IdempotencyRecord r, String lockToken) {
        return r.status() == IdempotencyRecord.Status.IN_PROGRESS && r.lockToken().equals(lockToken);
    }

    @Override
    public boolean renew(String scope, String key, String lockToken, Instant now) {
        AtomicReference<Boolean> renewed = new AtomicReference<>(false);
        rows.computeIfPresent(id(scope, key), (k, r) -> {
            if (!owns(r, lockToken)) {
                return r;
            }
            renewed.set(true);
            return new IdempotencyRecord(r.scope(), r.key(), r.method(), r.path(), r.requestHash(), r.status(), null,
                    null, lockToken, r.createdAt(), now, r.expiresAt());
        });
        return renewed.get();
    }

    @Override
    public boolean complete(String scope, String key, String lockToken, StoredResponse response, Instant now) {
        String id = id(scope, key);
        // One atomic step, because a heartbeat may renew the row at any moment.
        AtomicReference<IdempotencyRecord> before = new AtomicReference<>();
        IdempotencyRecord done = rows.computeIfPresent(id, (k, r) -> {
            if (!owns(r, lockToken)) {
                return r;
            }
            before.set(r);
            return new IdempotencyRecord(r.scope(), r.key(), r.method(), r.path(), r.requestHash(),
                    IdempotencyRecord.Status.COMPLETED, response.status(), response.body(), lockToken, r.createdAt(),
                    r.lockedAt(), r.expiresAt());
        });
        if (before.get() == null) {
            return false;
        }
        tx.onRollback(() -> rows.replace(id, done, before.get()));
        return true;
    }

    @Override
    public void release(String scope, String key, String lockToken) {
        rows.computeIfPresent(id(scope, key), (k, r) -> owns(r, lockToken) ? null : r);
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
