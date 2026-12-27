package dev.akdubey.ledger.idempotency;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.LedgerException;
import dev.akdubey.ledger.error.Problems;
import dev.akdubey.ledger.metrics.LedgerMetrics;
import dev.akdubey.ledger.store.Transactor;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stripe-style idempotency for every mutating request.
 * <ol>
 *   <li>First request with a key: an IN_PROGRESS row is inserted (the primary key wins races), the handler runs,
 *       and the response is stored and the key marked COMPLETED in the same database transaction as the
 *       business write. A 4xx answer is stored too (in its own transaction, after the business transaction rolled
 *       back), so a retry gets the same answer. A 5xx or unexpected failure deletes the IN_PROGRESS row, so the
 *       client can simply retry.</li>
 *   <li>Same key, same request, completed: the stored status and body are replayed with
 *       {@code Idempotent-Replayed: true}, from Redis when it has them, else from Postgres.</li>
 *   <li>Same key, different body, method or path: 422 {@code idempotency_key_reused}.</li>
 *   <li>Same key while the first request still runs: 409 {@code request_in_progress} with {@code Retry-After}.</li>
 *   <li>A running request renews its lock ({@link LockHeartbeat}) for up to ten lock timeouts, so it is not taken
 *       over while it works. A crash leaves IN_PROGRESS behind: once the lock is older than the lock timeout (30s)
 *       the next identical request takes the key over with a new fencing token. Should the original request still
 *       be alive after all (its process was frozen, could not reach the database, or it hung for longer than the
 *       renewals last), its completion no longer matches the token and its transaction rolls back, so only one
 *       result is ever stored.</li>
 * </ol>
 *
 * @author Animesh Kumar Dubey
 */
public class IdempotencyService {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyService.class);
    public static final int MAX_KEY_LENGTH = 255;
    public static final int RETRY_AFTER_SECONDS = 1;

    private final IdempotencyStore store;
    private final IdempotencyCache cache;
    private final Transactor tx;
    private final Clock clock;
    private final Duration ttl;
    private final Duration lockTimeout;
    private final LockHeartbeat heartbeat;
    private final ObjectMapper mapper;
    private final Problems problems;
    private final LedgerMetrics metrics;
    private final String storeName;

    public IdempotencyService(IdempotencyStore store, IdempotencyCache cache, Transactor tx, Clock clock,
                              Duration ttl, Duration lockTimeout, ObjectMapper mapper, LedgerMetrics metrics) {
        this.store = store;
        this.cache = cache;
        this.tx = tx;
        this.clock = clock;
        this.ttl = ttl;
        this.lockTimeout = lockTimeout;
        this.heartbeat = new LockHeartbeat(lockTimeout);
        this.mapper = mapper;
        this.problems = new Problems(mapper);
        this.metrics = metrics;
        this.storeName = store instanceof JdbcIdempotencyStore ? "postgres" : "memory";
    }

    /** A mutating request: who it belongs to, its key and what it asks for. */
    public record Request(String scope, String key, String method, String path, String requestHash) {
    }

    /** What a handler returns: status and a body object that is serialized once and stored. */
    public record Result(int status, Object body) {
    }

    /** The response to send, and whether (and from where) it was replayed. */
    public record Outcome(StoredResponse response, boolean replayed, String source) {
    }

    /** Checks the header: required, 1 to 255 visible ASCII characters. */
    public static String requireKey(String key) {
        if (key == null) {
            throw new LedgerException(ErrorCode.IDEMPOTENCY_KEY_MISSING,
                    "send an Idempotency-Key header (1 to 255 characters) with every POST");
        }
        if (key.isEmpty() || key.length() > MAX_KEY_LENGTH || !key.chars().allMatch(c -> c >= 0x21 && c <= 0x7e)) {
            throw new LedgerException(ErrorCode.IDEMPOTENCY_KEY_INVALID,
                    "Idempotency-Key must be 1 to 255 visible ASCII characters");
        }
        return key;
    }

    public Outcome execute(Request request, Supplier<Result> handler) {
        var cached = cache.get(request.scope(), request.key());
        if (cached.isPresent()) {
            IdempotencyCache.Cached c = cached.get();
            requireSameRequest(request, c.method(), c.path(), c.requestHash());
            metrics.replay(cache.source());
            log.info("Idempotent replay of {} {} key={} scope={} from {}", request.method(), request.path(),
                    request.key(), request.scope(), cache.source());
            return new Outcome(c.response(), true, cache.source());
        }
        String token = UUID.randomUUID().toString();
        IdempotencyStore.Begin begin = store.begin(request.scope(), request.key(), request.method(), request.path(),
                request.requestHash(), clock.instant(), ttl, lockTimeout, token);
        if (begin instanceof IdempotencyStore.Existing(IdempotencyRecord existing)) {
            requireSameRequest(request, existing.method(), existing.path(), existing.requestHash());
            if (existing.status() == IdempotencyRecord.Status.COMPLETED) {
                metrics.replay(storeName);
                log.info("Idempotent replay of {} {} key={} scope={} from {}", request.method(), request.path(),
                        request.key(), request.scope(), storeName);
                cacheAfterCommit(request, existing.response(), existing.expiresAt());
                return new Outcome(existing.response(), true, storeName);
            }
            metrics.idempotencyConflict("request_in_progress");
            log.info("Request in progress for key={} scope={}: 409", request.key(), request.scope());
            throw new LedgerException(ErrorCode.REQUEST_IN_PROGRESS,
                    "a request with this Idempotency-Key is still being processed; retry after "
                            + RETRY_AFTER_SECONDS + "s",
                    Map.of("retry_after_seconds", RETRY_AFTER_SECONDS));
        }
        IdempotencyStore.Started started = (IdempotencyStore.Started) begin;
        if (started.tookOver()) {
            metrics.idempotencyTakeover();
            log.warn("Took over stale IN_PROGRESS key={} scope={} (lock older than {})", request.key(),
                    request.scope(), lockTimeout);
        }
        try (var beat = heartbeat.start("key=" + request.key() + " scope=" + request.scope(),
                () -> store.renew(request.scope(), request.key(), started.lockToken(), clock.instant()))) {
            return run(request, started, handler);
        }
    }

    private Outcome run(Request request, IdempotencyStore.Started started, Supplier<Result> handler) {
        String token = started.lockToken();
        try {
            StoredResponse response = tx.inTransaction(() -> {
                StoredResponse r = serialize(handler.get());
                completeOrFail(request, token, r);
                return r;
            });
            cacheAfterCommit(request, response, started.expiresAt());
            return new Outcome(response, false, null);
        } catch (LedgerException e) {
            if (!e.code().status().is4xxClientError()) {
                store.release(request.scope(), request.key(), token);
                throw e;
            }
            // The business transaction rolled back; store the problem on its own so a retry gets the same answer.
            StoredResponse problem = problems.render(e, request.path());
            tx.inTransaction(() -> {
                completeOrFail(request, token, problem);
                return null;
            });
            cacheAfterCommit(request, problem, started.expiresAt());
            return new Outcome(problem, false, null);
        } catch (RuntimeException | Error e) {
            store.release(request.scope(), request.key(), token);
            throw e;
        }
    }

    private void completeOrFail(Request request, String token, StoredResponse response) {
        if (!store.complete(request.scope(), request.key(), token, response, clock.instant())) {
            // Fenced: another request took the key over after our lock timed out. Roll back our work.
            throw new IllegalStateException("Idempotency-Key " + request.key() + " was taken over by a newer request");
        }
    }

    /** Caches the response for what is left of the key's lifetime, so the cache never outlives the stored row. */
    private void cacheAfterCommit(Request request, StoredResponse response, Instant expiresAt) {
        tx.afterCommit(() -> {
            Duration left = Duration.between(clock.instant(), expiresAt);
            if (left.toMillis() > 0) {
                cache.put(request.scope(), request.key(), new IdempotencyCache.Cached(request.method(),
                        request.path(), request.requestHash(), response), left);
            }
        });
    }

    private void requireSameRequest(Request request, String method, String path, String hash) {
        if (!request.method().equals(method) || !request.path().equals(path) || !request.requestHash().equals(hash)) {
            metrics.idempotencyConflict("idempotency_key_reused");
            log.warn("Idempotency-Key reused with a different request: key={} scope={} {} {}", request.key(),
                    request.scope(), request.method(), request.path());
            throw new LedgerException(ErrorCode.IDEMPOTENCY_KEY_REUSED,
                    "this Idempotency-Key was used for a different request (" + method + " " + path
                            + "); use a new key for a new request");
        }
    }

    private StoredResponse serialize(Result result) {
        try {
            return new StoredResponse(result.status(), mapper.writeValueAsString(result.body()));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("cannot serialize response", e);
        }
    }

    public int purgeExpired() {
        return store.purgeExpired(clock.instant());
    }
}
