package dev.akdubey.ledger.idempotency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.LedgerException;
import dev.akdubey.ledger.payment.Payment;
import dev.akdubey.ledger.payment.PaymentState;
import dev.akdubey.ledger.security.Actor;
import dev.akdubey.ledger.support.TestLedger;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Idempotency semantics on the in-memory store: replay, key reuse, in-progress conflicts, stored 4xx answers,
 * released 5xx keys, takeover of stale locks with fencing, renewal of a running request's lock and its end, expiry,
 * and a burst of concurrent identical requests.
 *
 * @author Animesh Kumar Dubey
 */
class IdempotencyServiceTest {

    final TestLedger t = new TestLedger();
    static final String M = "cobalt-cycles";

    @BeforeEach
    void merchant() {
        t.payments.createMerchant(M, "Cobalt Cycles", 250, 25L);
    }

    IdempotencyService.Request req(String key, String body) {
        return new IdempotencyService.Request(M, key, "POST", "/v1/payments", RequestHasher.hashJson(body));
    }

    IdempotencyService.Result createPayment(String customer) {
        Payment p = t.payments.create(t.payment(M, 5_000, "USD", customer, false), Actor.LOCAL);
        return new IdempotencyService.Result(201, java.util.Map.of("id", p.id(), "state", p.state().name()));
    }

    @Test
    void secondCallReplaysTheStoredResponseWithoutRunningAgain() {
        AtomicInteger runs = new AtomicInteger();
        var first = t.idempotency.execute(req("k1", "{\"a\":1}"), () -> {
            runs.incrementAndGet();
            return createPayment("c1");
        });
        var second = t.idempotency.execute(req("k1", "{ \"a\" : 1 }"), () -> {
            runs.incrementAndGet();
            return createPayment("c1");
        });
        assertThat(runs).hasValue(1);
        assertThat(first.replayed()).isFalse();
        assertThat(second.replayed()).isTrue();
        assertThat(second.source()).isEqualTo("memory");
        assertThat(second.response()).isEqualTo(first.response());
        assertThat(t.payments.list(null, M, 10)).hasSize(1);
        assertThat(t.metrics.count("ledger.idempotent.replays", "source", "memory")).isEqualTo(1.0);
    }

    @Test
    void sameKeyWithADifferentBodyIs422() {
        t.idempotency.execute(req("k1", "{\"a\":1}"), () -> createPayment("c1"));
        assertThatThrownBy(() -> t.idempotency.execute(req("k1", "{\"a\":2}"), () -> createPayment("c2")))
                .extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.IDEMPOTENCY_KEY_REUSED);
        assertThatThrownBy(() -> t.idempotency.execute(new IdempotencyService.Request(M, "k1", "POST",
                "/v1/other", RequestHasher.hashJson("{\"a\":1}")), () -> createPayment("c2")))
                .extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.IDEMPOTENCY_KEY_REUSED);
    }

    @Test
    void keysAreScopedPerMerchant() {
        t.payments.createMerchant("juniper-tea", "Juniper Tea House", null, null);
        t.idempotency.execute(req("shared", "{}"), () -> createPayment("c1"));
        var other = t.idempotency.execute(new IdempotencyService.Request("juniper-tea", "shared", "POST",
                "/v1/payments", RequestHasher.hashJson("{}")), () -> createPayment("c2"));
        assertThat(other.replayed()).isFalse();
    }

    @Test
    void aKeyStillRunningIs409() {
        t.idempotencyStore.begin(M, "busy", "POST", "/v1/payments", RequestHasher.hashJson("{}"), t.clock.instant(),
                Duration.ofHours(24), Duration.ofSeconds(30), "other-token");
        assertThatThrownBy(() -> t.idempotency.execute(req("busy", "{}"), () -> createPayment("c1")))
                .isInstanceOfSatisfying(LedgerException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.REQUEST_IN_PROGRESS);
                    assertThat(e.properties()).containsEntry("retry_after_seconds", 1);
                });
    }

    @Test
    void aStaleInProgressKeyIsTakenOverAfterTheLockTimeoutAndTheOldOwnerIsFenced() {
        String hash = RequestHasher.hashJson("{}");
        t.idempotencyStore.begin(M, "crashed", "POST", "/v1/payments", hash, t.clock.instant(),
                Duration.ofHours(24), Duration.ofSeconds(30), "dead-token");
        t.clock.advance(Duration.ofSeconds(31));

        var outcome = t.idempotency.execute(req("crashed", "{}"), () -> createPayment("c1"));
        assertThat(outcome.replayed()).isFalse();
        assertThat(outcome.response().status()).isEqualTo(201);
        assertThat(t.metrics.count("ledger.idempotency.takeovers", "kind", "stale_lock")).isEqualTo(1.0);
        // The crashed request, should it wake up, can no longer complete the key.
        assertThat(t.idempotencyStore.complete(M, "crashed", "dead-token", new StoredResponse(201, "{}"),
                t.clock.instant())).isFalse();
    }

    @Test
    void businessErrorsAreStoredAndReplayed() {
        var first = t.idempotency.execute(req("k-bad", "{}"), () -> {
            t.payments.create(t.payment(M, 5_000, "USD", "c1", false), Actor.LOCAL);
            throw new LedgerException(ErrorCode.REFUND_EXCEEDS_CAPTURED, "nope");
        });
        assertThat(first.response().status()).isEqualTo(422);
        assertThat(first.response().body()).contains("\"code\":\"invalid_amount\"");
        // The payment created before the error was rolled back with the business transaction.
        assertThat(t.payments.list(null, M, 10)).isEmpty();
        var again = t.idempotency.execute(req("k-bad", "{}"), () -> createPayment("c1"));
        assertThat(again.replayed()).isTrue();
        assertThat(again.response()).isEqualTo(first.response());
    }

    @Test
    void unexpectedFailuresReleaseTheKeySoARetryRuns() {
        assertThatThrownBy(() -> t.idempotency.execute(req("k-5xx", "{}"), () -> {
            throw new IllegalStateException("database fell over");
        })).hasMessage("database fell over");
        var retry = t.idempotency.execute(req("k-5xx", "{}"), () -> createPayment("c1"));
        assertThat(retry.replayed()).isFalse();
        assertThat(retry.response().status()).isEqualTo(201);
    }

    @Test
    void expiredKeysStartOver() {
        t.idempotency.execute(req("old", "{}"), () -> createPayment("c1"));
        t.clock.advance(Duration.ofHours(25));
        var fresh = t.idempotency.execute(req("old", "{\"x\":1}"), () -> createPayment("c2"));
        assertThat(fresh.replayed()).isFalse();
        assertThat(t.idempotency.purgeExpired()).isZero();
        t.clock.advance(Duration.ofHours(25));
        assertThat(t.idempotency.purgeExpired()).isEqualTo(1);
    }

    @Test
    void validatesTheHeader() {
        assertThatThrownBy(() -> IdempotencyService.requireKey(null))
                .extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.IDEMPOTENCY_KEY_MISSING);
        assertThatThrownBy(() -> IdempotencyService.requireKey(""))
                .extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.IDEMPOTENCY_KEY_INVALID);
        assertThatThrownBy(() -> IdempotencyService.requireKey("x".repeat(256)))
                .extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.IDEMPOTENCY_KEY_INVALID);
        assertThat(IdempotencyService.requireKey("x".repeat(255))).hasSize(255);
    }

    @Test
    void twentyConcurrentIdenticalRequestsCreateExactlyOnePayment() throws Exception {
        int n = 20;
        ExecutorService pool = Executors.newFixedThreadPool(n);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<String>> results = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            results.add(pool.submit(() -> {
                start.await();
                try {
                    var o = t.idempotency.execute(req("burst", "{\"amount\":5000}"), () -> {
                        sleep(50); // keep the first request in flight while the others arrive
                        return createPayment("burst-customer");
                    });
                    return o.replayed() ? "replay" : "fresh";
                } catch (LedgerException e) {
                    return e.code().code();
                }
            }));
        }
        start.countDown();
        List<String> outcomes = new ArrayList<>();
        for (Future<String> f : results) {
            outcomes.add(f.get());
        }
        pool.shutdown();
        assertThat(outcomes).filteredOn("fresh"::equals).hasSize(1);
        assertThat(outcomes).filteredOn(o -> o.equals("replay") || o.equals("request_in_progress")).hasSize(n - 1);
        assertThat(t.payments.list(null, M, 100)).hasSize(1)
                .allSatisfy(p -> assertThat(p.state()).isEqualTo(PaymentState.AUTHORIZED));
        assertThat(t.ledger.transactionCount()).isEqualTo(1);
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    void aRunningRequestKeepsItsKeyPastTheLockTimeout() throws Exception {
        IdempotencyService service = new IdempotencyService(t.idempotencyStore, IdempotencyCache.NONE, t.tx,
                Clock.systemUTC(), Duration.ofHours(24), Duration.ofMillis(600), t.mapper, t.metrics);
        CountDownLatch running = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        var first = pool.submit(() -> service.execute(req("slow", "{}"), () -> {
            running.countDown();
            try {
                finish.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
            return createPayment("slow");
        }));
        running.await();
        sleep(1_500); // two and a half lock timeouts
        assertThatThrownBy(() -> service.execute(req("slow", "{}"), () -> createPayment("second")))
                .extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.REQUEST_IN_PROGRESS);
        finish.countDown();
        assertThat(first.get().response().status()).isEqualTo(201);
        pool.shutdown();
        assertThat(t.payments.list(null, M, 10)).hasSize(1);
    }

    @Test
    void aRequestThatHangsLosesItsKeyInTheEnd() throws Exception {
        Duration lockTimeout = Duration.ofMillis(200);
        IdempotencyService service = new IdempotencyService(t.idempotencyStore, IdempotencyCache.NONE, t.tx,
                Clock.systemUTC(), Duration.ofHours(24), lockTimeout, t.mapper, t.metrics);
        CountDownLatch running = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        var hung = pool.submit(() -> service.execute(req("hung", "{}"), () -> {
            running.countDown();
            try {
                finish.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
            return createPayment("hung");
        }));
        running.await();
        // The store is asked directly: in memory a second handler would wait for the hung one's transaction.
        IdempotencyStore.Begin retry = null;
        for (int i = 0; i < 100 && !(retry instanceof IdempotencyStore.Started); i++) {
            sleep(100);
            retry = t.idempotencyStore.begin(M, "hung", "POST", "/v1/payments", RequestHasher.hashJson("{}"),
                    Clock.systemUTC().instant(), Duration.ofHours(24), lockTimeout, "retry-token");
        }
        assertThat(retry).isInstanceOfSatisfying(IdempotencyStore.Started.class,
                s -> assertThat(s.tookOver()).isTrue());
        finish.countDown();
        assertThatThrownBy(hung::get).hasStackTraceContaining("was taken over by a newer request");
        pool.shutdown();
        assertThat(t.payments.list(null, M, 10)).isEmpty();
    }

    @Test
    void cachedResponsesLiveOnlyAsLongAsTheKey() {
        Map<String, IdempotencyCache.Cached> entries = new HashMap<>();
        List<Duration> ttls = new ArrayList<>();
        IdempotencyCache cache = new IdempotencyCache() {
            @Override
            public Optional<Cached> get(String scope, String key) {
                return Optional.ofNullable(entries.get(key));
            }

            @Override
            public void put(String scope, String key, Cached value, Duration ttl) {
                entries.put(key, value);
                ttls.add(ttl);
            }
        };
        IdempotencyService service = new IdempotencyService(t.idempotencyStore, cache, t.tx, t.clock,
                Duration.ofHours(24), Duration.ofSeconds(30), t.mapper, t.metrics);
        service.execute(req("k1", "{}"), () -> createPayment("c1"));
        t.clock.advance(Duration.ofHours(23));
        entries.clear(); // evicted, so the replay comes from the store and is cached again
        assertThat(service.execute(req("k1", "{}"), () -> createPayment("c1")).source()).isEqualTo("memory");
        // A takeover keeps the first request's expiry too.
        t.idempotencyStore.begin(M, "k2", "POST", "/v1/payments", RequestHasher.hashJson("{}"), t.clock.instant(),
                Duration.ofHours(24), Duration.ofSeconds(30), "dead-token");
        t.clock.advance(Duration.ofHours(1));
        service.execute(req("k2", "{}"), () -> createPayment("c2"));
        assertThat(ttls).containsExactly(Duration.ofHours(24), Duration.ofHours(1), Duration.ofHours(23));
    }
}
