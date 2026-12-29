package dev.frauddecisioning.decision;

import static dev.frauddecisioning.TestData.T0;
import static dev.frauddecisioning.TestData.rules;
import static dev.frauddecisioning.TestData.tx;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.frauddecisioning.TestData;
import dev.frauddecisioning.events.EventLog;
import dev.frauddecisioning.events.ReplayService;
import dev.frauddecisioning.features.FeatureSnapshot;
import dev.frauddecisioning.features.InMemoryFeatureStore;
import dev.frauddecisioning.model.ModelResult;
import dev.frauddecisioning.model.ModelScorer;
import dev.frauddecisioning.review.ReviewCase;
import dev.frauddecisioning.review.ReviewQueue;
import dev.frauddecisioning.rules.RulesEngine;
import dev.frauddecisioning.stats.DecisionStats;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for the decision service: idempotency, concurrency, rules fallback,
 * hard rules, reviews and replay.
 *
 * @author Animesh Kumar Dubey
 */
class DecisionServiceTest {

    /** Test scorer: counts calls and delegates to a function, which may throw or sleep. */
    static final class StubScorer implements ModelScorer {
        final AtomicInteger calls = new AtomicInteger();
        final Function<Map<String, Double>, ModelResult> fn;

        StubScorer(Function<Map<String, Double>, ModelResult> fn) {
            this.fn = fn;
        }

        @Override
        public ModelResult score(Map<String, Double> features) {
            calls.incrementAndGet();
            return fn.apply(features);
        }

        @Override
        public String modelVersion() {
            return "stub-1";
        }
    }

    private final Clock clock = Clock.fixed(T0, ZoneOffset.UTC);
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final InMemoryFeatureStore store = new InMemoryFeatureStore();
    private final ReviewQueue reviews = new ReviewQueue(clock);
    private final EventLog eventLog = new EventLog(clock, List.of());
    private final DecisionStats stats = new DecisionStats(100);

    @AfterEach
    void shutdown() {
        executor.shutdownNow();
    }

    private DecisionService service(ModelScorer scorer) {
        return service(scorer, Duration.ofMillis(50));
    }

    private DecisionService service(ModelScorer scorer, Duration modelBudget) {
        return new DecisionService(store, scorer, new RulesEngine(rules(), 0.30, 0.80), reviews, eventLog, stats,
                executor, modelBudget);
    }

    private static StubScorer constant(double score) {
        return new StubScorer(f -> new ModelResult(score, List.of()));
    }

    @Test
    void sameTransactionIdReturnsStoredDecisionWithoutRescoring() {
        StubScorer scorer = constant(0.05);
        DecisionService service = service(scorer);
        Transaction tx = tx("tx-1", "acct-1", "25.00", T0);

        ScoreOutcome first = service.score(tx);
        ScoreOutcome second = service.score(tx);

        assertThat(first.idempotentReplay()).isFalse();
        assertThat(second.idempotentReplay()).isTrue();
        assertThat(second.response()).isEqualTo(first.response());
        assertThat(scorer.calls).hasValue(1);
        assertThat(eventLog.size()).isEqualTo(1);
        assertThat(store.describe("acct-1")).get().extracting(v -> v.transactionsRetained()).isEqualTo(1);
        assertThat(stats.snapshot().idempotentReplays()).isEqualTo(1);
    }

    @Test
    void theSameIdWithOtherDetailsIsAConflict() {
        DecisionService service = service(constant(0.05));
        service.score(tx("tx-1", "acct-1", "1.00", T0));

        assertThatThrownBy(() -> service.score(tx("tx-1", "acct-1", "9000.00", T0)))
                .isInstanceOf(TransactionConflictException.class);
        assertThatThrownBy(() -> service.score(tx("tx-1", "acct-1", "1.00", "grocery", "US", "dev-b", T0)))
                .isInstanceOf(TransactionConflictException.class);

        assertThat(eventLog.size()).isEqualTo(1);
        assertThat(stats.snapshot().idempotentReplays()).isZero();
    }

    @Test
    void concurrentDuplicatesAreScoredOnce() throws Exception {
        StubScorer scorer = constant(0.05);
        DecisionService service = service(scorer);
        Transaction tx = tx("tx-dup", "acct-1", "25.00", T0);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<ScoreOutcome>> futures = new ArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
            for (int i = 0; i < 16; i++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    return service.score(tx);
                }));
            }
            start.countDown();
            long fresh = 0;
            for (Future<ScoreOutcome> f : futures) {
                if (!f.get().idempotentReplay()) {
                    fresh++;
                }
            }
            assertThat(fresh).isEqualTo(1);
        }
        assertThat(scorer.calls).hasValue(1);
        assertThat(eventLog.size()).isEqualTo(1);
    }

    @Test
    void manyConcurrentRequestsOnVirtualThreadsStayWithinTheModelBudget() throws Exception {
        // Regression guard: blocking on the scoring future inside a monitor pins carrier threads,
        // starves the scoring tasks and turns every request into a MODEL_TIMEOUT fallback.
        // The budget is wider than production's 50 ms so that a busy CI machine scheduling 2,000 requests
        // at once does not cause timeouts on its own; with pinning, requests would still starve and fall back.
        DecisionService service = service(constant(0.05), Duration.ofMillis(500));
        List<Future<ScoreOutcome>> futures = new ArrayList<>();
        try (ExecutorService requests = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 2_000; i++) {
                Transaction tx = tx("load-" + i, "acct-" + (i % 50), "20.00", T0.plusSeconds(i));
                futures.add(requests.submit(() -> service.score(tx)));
            }
            for (Future<ScoreOutcome> f : futures) {
                f.get();
            }
        }
        assertThat(stats.snapshot().total()).isEqualTo(2_000);
        assertThat(stats.snapshot().fallbacks()).isZero();
    }

    @Test
    void fallsBackToRulesWhenScorerThrows() {
        DecisionService service = service(new StubScorer(f -> {
            throw new IllegalStateException("boom");
        }));

        ScoreResponse small = service.score(tx("tx-1", "acct-1", "25.00", T0)).response();
        ScoreResponse large = service.score(tx("tx-2", "acct-2", "2500.00", T0)).response();

        assertThat(small.fallbackUsed()).isTrue();
        assertThat(small.score()).isNull();
        assertThat(small.decision()).isEqualTo(Decision.APPROVE);
        assertThat(small.reasons()).containsExactly(DecisionService.MODEL_ERROR);
        assertThat(large.decision()).isEqualTo(Decision.REVIEW);
        assertThat(large.reasons()).containsExactly(DecisionService.MODEL_ERROR, "FALLBACK_HIGH_AMOUNT");
        assertThat(stats.snapshot().fallbacks()).isEqualTo(2);
    }

    @Test
    void fallsBackToRulesWhenScorerExceedsTimeBudget() {
        DecisionService service = service(new StubScorer(f -> {
            try {
                Thread.sleep(1_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new ModelResult(0.01, List.of());
        }));

        ScoreResponse response = service.score(tx("tx-1", "acct-1", "25.00", T0)).response();

        assertThat(response.fallbackUsed()).isTrue();
        assertThat(response.reasons()).contains(DecisionService.MODEL_TIMEOUT);
        assertThat(response.latencyMs()).isLessThan(500);
    }

    @Test
    void hardRuleDeclinesEvenWithALowScore() {
        ScoreResponse response = service(constant(0.01))
                .score(tx("tx-1", "acct-1", "25.00", "grocery", "KP", "d", T0)).response();
        assertThat(response.decision()).isEqualTo(Decision.DECLINE);
        assertThat(response.reasons()).contains(RulesEngine.BLOCKED_COUNTRY);
        assertThat(response.score()).isEqualTo(0.01);
    }

    @Test
    void reviewBandLandsInTheReviewQueue() {
        ScoreResponse response = service(constant(0.55)).score(tx("tx-r", "acct-1", "300.00", T0)).response();

        assertThat(response.decision()).isEqualTo(Decision.REVIEW);
        assertThat(reviews.list(Optional.of(ReviewCase.Status.PENDING)))
                .singleElement()
                .satisfies(c -> {
                    assertThat(c.id()).isEqualTo("tx-r");
                    assertThat(c.score()).isEqualTo(0.55);
                });
    }

    @Test
    void aLongResolvedListKeepsTheCaseResolvedLast() {
        AtomicInteger seconds = new AtomicInteger();
        ReviewQueue queue = new ReviewQueue(new Clock() {
            @Override
            public Instant instant() {
                return T0.plusSeconds(seconds.incrementAndGet());
            }

            @Override
            public ZoneId getZone() {
                return ZoneOffset.UTC;
            }

            @Override
            public Clock withZone(ZoneId zone) {
                return this;
            }
        });
        ScoreResponse review = new ScoreResponse("r", Decision.REVIEW, 0.5, List.of(), "stub-1", 1.0, false);
        for (int i = 1; i <= 1001; i++) {
            queue.enqueue(tx("tx-" + i, "acct-1", "1.00", T0), review);
        }
        assertThat(queue.list(Optional.of(ReviewCase.Status.PENDING))).hasSize(1000)
                .first().extracting(ReviewCase::id).isEqualTo("tx-1");
        for (int i = 1; i <= 1001; i++) {
            queue.resolve("tx-" + i, Decision.APPROVE, null, TestData.REVIEWER);
        }
        assertThat(queue.list(Optional.of(ReviewCase.Status.RESOLVED))).hasSize(1000)
                .first().extracting(ReviewCase::id).isEqualTo("tx-1001");
    }

    @Test
    void replayRebuildsFeatureStateFromTheEventLog() {
        DecisionService service = service(constant(0.05));
        for (int i = 0; i < 5; i++) {
            service.score(tx("tx-" + i, "acct-1", "10.0" + i, "grocery", i < 3 ? "US" : "GB", "dev-" + (i % 2),
                    T0.plus(Duration.ofMinutes(15L * i))));
        }
        service.score(tx("tx-other", "acct-2", "99.00", T0));
        Transaction probe = tx("probe", "acct-1", "1.00", "grocery", "US", "dev-0", T0.plus(Duration.ofHours(1)));
        FeatureSnapshot before = store.snapshot(probe);
        var viewBefore = store.describe("acct-1").orElseThrow();

        store.clear();
        assertThat(store.snapshot(probe)).isEqualTo(FeatureSnapshot.empty());

        ReplayService.ReplayResult result = new ReplayService(eventLog, store).replay();

        assertThat(result.eventsReplayed()).isEqualTo(6);
        assertThat(result.accountsRebuilt()).isEqualTo(2);
        assertThat(store.snapshot(probe)).isEqualTo(before);
        assertThat(store.describe("acct-1")).contains(viewBefore);
        assertThat(before.count1h()).isEqualTo(4);
        assertThat(before.countryMismatch()).isTrue();
    }
}
