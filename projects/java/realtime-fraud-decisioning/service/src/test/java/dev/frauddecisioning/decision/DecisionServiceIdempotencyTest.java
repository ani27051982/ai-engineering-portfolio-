package dev.frauddecisioning.decision;

import static dev.frauddecisioning.TestData.T0;
import static dev.frauddecisioning.TestData.rules;
import static dev.frauddecisioning.TestData.tx;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.frauddecisioning.events.DecisionEvent;
import dev.frauddecisioning.events.ReplayService;
import dev.frauddecisioning.features.FeatureSnapshot;
import dev.frauddecisioning.features.InMemoryFeatureStore;
import dev.frauddecisioning.idempotency.IdempotencyGuard;
import dev.frauddecisioning.model.FraudModel;
import dev.frauddecisioning.model.LogisticModelScorer;
import dev.frauddecisioning.model.ModelLoader;
import dev.frauddecisioning.model.ModelResult;
import dev.frauddecisioning.review.ReviewCase;
import dev.frauddecisioning.review.Reviewer;
import dev.frauddecisioning.rules.RulesEngine;
import dev.frauddecisioning.stats.DecisionStats;
import dev.frauddecisioning.store.DecisionStore;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.DefaultResourceLoader;
import tools.jackson.databind.ObjectMapper;

/** The guard and durable store paths of DecisionService, with fakes in place of Redis and Postgres.
 *
 * @author Animesh Kumar Dubey
 */
class DecisionServiceIdempotencyTest {

    /** A durable store fake: a map plus an optional "another replica already wrote this" answer. */
    static final class FakeDurableStore implements DecisionStore {
        final Map<String, ScoreResponse> rows = new ConcurrentHashMap<>();
        final Map<String, Transaction> decided = new ConcurrentHashMap<>();
        Consumer<Consumer<Transaction>> history = consumer -> { };
        ScoreResponse winnerOnInsert;
        RuntimeException failOnInsert;
        int lookups;

        @Override
        public boolean durable() {
            return true;
        }

        @Override
        public Optional<ScoreResponse> findDecision(Transaction tx) {
            lookups++;
            if (!decided.getOrDefault(tx.transactionId(), tx).sameAs(tx)) {
                throw new TransactionConflictException(tx.transactionId());
            }
            return Optional.ofNullable(rows.get(tx.transactionId()));
        }

        @Override
        public Optional<ScoreResponse> recordDecision(Transaction tx, ScoreResponse response) {
            if (failOnInsert != null) {
                throw failOnInsert;
            }
            if (winnerOnInsert != null) {
                return Optional.of(winnerOnInsert);
            }
            rows.put(tx.transactionId(), response);
            decided.put(tx.transactionId(), tx);
            return Optional.empty();
        }

        @Override
        public ReviewCase resolveReview(String transactionId, Decision outcome, String note, Reviewer by) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<ReviewCase> findReview(String transactionId) {
            return Optional.empty();
        }

        @Override
        public List<ReviewCase> reviews(Optional<ReviewCase.Status> status) {
            return List.of();
        }

        @Override
        public long pendingReviews() {
            return 0;
        }

        @Override
        public List<DecisionEvent> recentEvents(int limit) {
            return List.of();
        }

        @Override
        public void forEachDecidedTransaction(Consumer<Transaction> consumer) {
            history.accept(consumer);
        }
    }

    static final class FakeGuard implements IdempotencyGuard {
        Claim answer = Claim.NEW;
        final List<String> released = new ArrayList<>();

        @Override
        public Claim claim(String transactionId) {
            return answer;
        }

        @Override
        public void release(String transactionId) {
            released.add(transactionId);
        }
    }

    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final FakeDurableStore store = new FakeDurableStore();
    private final FakeGuard guard = new FakeGuard();
    private final DecisionStats stats = new DecisionStats(100);
    private final DecisionServiceTest.StubScorer scorer =
            new DecisionServiceTest.StubScorer(f -> new ModelResult(0.05, List.of()));

    @AfterEach
    void shutdown() {
        executor.shutdownNow();
    }

    private DecisionService service(Duration inFlightWait) {
        return new DecisionService(new InMemoryFeatureStore(), scorer, new RulesEngine(rules(), 0.30, 0.80), store,
                guard, stats, executor, Duration.ofMillis(200), inFlightWait);
    }

    private static ScoreResponse stored(String id) {
        return new ScoreResponse(id, Decision.DECLINE, 0.91, List.of("NEW_DEVICE"), "fraud-lr-1.0.0", 0.4, false);
    }

    @Test
    void aNewIdSkipsTheStoreLookupAndLaterDuplicatesAreServedFromTheStore() {
        DecisionService service = service(Duration.ZERO);

        ScoreOutcome first = service.score(tx("tx-1", "acct-1", "25.00", T0));
        assertThat(first.idempotentReplay()).isFalse();
        assertThat(store.lookups).isZero();
        assertThat(service.storedDecisions()).as("durable store: nothing kept in process").isZero();

        guard.answer = IdempotencyGuard.Claim.SEEN;
        ScoreOutcome again = service.score(tx("tx-1", "acct-1", "25.00", T0));
        assertThat(again.idempotentReplay()).isTrue();
        assertThat(again.response()).isEqualTo(first.response());
        assertThat(scorer.calls).hasValue(1);
        assertThat(stats.snapshot().idempotentReplays()).isEqualTo(1);
    }

    @Test
    void withoutAGuardAnswerTheStoreIsCheckedFirst() {
        store.rows.put("tx-old", stored("tx-old"));
        guard.answer = IdempotencyGuard.Claim.UNKNOWN;

        ScoreOutcome outcome = service(Duration.ZERO).score(tx("tx-old", "acct-1", "25.00", T0));

        assertThat(outcome.idempotentReplay()).isTrue();
        assertThat(outcome.response().decision()).isEqualTo(Decision.DECLINE);
        assertThat(scorer.calls).hasValue(0);
    }

    @Test
    void aSeenIdWaitsForTheOtherReplicasDecision() throws Exception {
        guard.answer = IdempotencyGuard.Claim.SEEN;
        DecisionService service = service(Duration.ofSeconds(2));
        Thread writer = Thread.ofVirtual().start(() -> {
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            store.rows.put("tx-2", stored("tx-2"));
        });

        ScoreOutcome outcome = service.score(tx("tx-2", "acct-1", "25.00", T0));
        writer.join();

        assertThat(outcome.idempotentReplay()).isTrue();
        assertThat(outcome.response()).isEqualTo(stored("tx-2"));
        assertThat(scorer.calls).hasValue(0);
    }

    @Test
    void losingTheInsertRaceReturnsTheWinnersDecision() {
        store.winnerOnInsert = stored("tx-3");

        ScoreOutcome outcome = service(Duration.ZERO).score(tx("tx-3", "acct-1", "25.00", T0));

        assertThat(outcome.idempotentReplay()).isTrue();
        assertThat(outcome.response()).isEqualTo(stored("tx-3"));
        assertThat(stats.snapshot().total()).as("only the winner counts the decision").isZero();
    }

    @Test
    void aFailedWriteReleasesTheGuardSoARetryCanDecide() {
        store.failOnInsert = new IllegalStateException("database unavailable");
        DecisionService service = service(Duration.ZERO);

        assertThatThrownBy(() -> service.score(tx("tx-4", "acct-1", "25.00", T0)))
                .hasMessage("database unavailable");
        assertThat(guard.released).containsExactly("tx-4");

        store.failOnInsert = null;
        assertThat(service.score(tx("tx-4", "acct-1", "25.00", T0)).idempotentReplay()).isFalse();
    }

    /** The service with the committed model, for the tests in which the features decide. */
    private DecisionService withTheRealModel(InMemoryFeatureStore features) {
        FraudModel model = ModelLoader.load(new DefaultResourceLoader(), new ObjectMapper(),
                "classpath:model/fraud_model.json");
        return new DecisionService(features, new LogisticModelScorer(model),
                new RulesEngine(rules(), model.threshold(), 0.80), store, guard, stats, executor,
                Duration.ofSeconds(2), Duration.ZERO);
    }

    @Test
    void aRetryAfterAFailedWriteIsScoredLikeTheFirstAttempt() {
        InMemoryFeatureStore features = new InMemoryFeatureStore();
        DecisionService service = withTheRealModel(features);
        service.score(tx("tx-1001", "acct-42", "42.50", "grocery", "US", "dev-a", Instant.parse("2026-12-01T14:05:00Z")));
        Transaction risky = tx("tx-1002", "acct-42", "899.00", "electronics", "GB", "dev-b",
                Instant.parse("2026-12-02T02:10:00Z"));

        store.failOnInsert = new IllegalStateException("database unavailable");
        assertThatThrownBy(() -> service.score(risky)).hasMessage("database unavailable");
        store.failOnInsert = null;
        ScoreResponse retry = service.score(risky).response();

        assertThat(retry.score()).isEqualTo(0.730733);
        assertThat(retry.decision()).isEqualTo(Decision.REVIEW);
        assertThat(features.describe("acct-42")).get().extracting(v -> v.transactionsRetained()).isEqualTo(2);
    }

    @Test
    void theSameIdWithOtherDetailsIsAConflictNotTheStoredDecision() {
        DecisionService service = service(Duration.ZERO);
        ScoreOutcome first = service.score(tx("tx-5", "acct-1", "1.00", T0));
        for (IdempotencyGuard.Claim answer : IdempotencyGuard.Claim.values()) {
            guard.answer = answer;
            assertThatThrownBy(() -> service.score(tx("tx-5", "acct-1", "9000.00", T0)))
                    .isInstanceOf(TransactionConflictException.class);
        }
        guard.answer = IdempotencyGuard.Claim.SEEN;
        assertThat(service.score(tx("tx-5", "acct-1", "1.0", T0)).response()).isEqualTo(first.response());
        assertThat(store.rows).hasSize(1);
    }

    @Test
    void aWrongReuseAfterTheRedisKeysExpiredDoesNotBlockTheRightRetry() {
        Transaction original = tx("tx-6", "acct-1", "1.00", T0);
        ScoreResponse decided = service(Duration.ZERO).score(original).response();
        // A new service has an empty feature store, and the guard says NEW: every 24 hour key is gone.
        DecisionService later = service(Duration.ZERO);
        store.failOnInsert = new TransactionConflictException("tx-6"); // what the primary key leads to
        assertThatThrownBy(() -> later.score(tx("tx-6", "acct-1", "9000.00", T0)))
                .isInstanceOf(TransactionConflictException.class);

        ScoreOutcome retry = later.score(original);

        assertThat(retry.idempotentReplay()).isTrue();
        assertThat(retry.response()).isEqualTo(decided);
        assertThatThrownBy(() -> later.score(tx("tx-6", "acct-1", "2.00", T0)))
                .isInstanceOf(TransactionConflictException.class);
    }

    @Test
    void otherDetailsThanAnAttemptThatWasNeverStoredAreAConflict() {
        DecisionService service = service(Duration.ZERO);
        store.failOnInsert = new IllegalStateException("database unavailable");
        assertThatThrownBy(() -> service.score(tx("tx-7", "acct-1", "1.00", T0))).hasMessage("database unavailable");
        store.failOnInsert = null;

        assertThatThrownBy(() -> service.score(tx("tx-7", "acct-1", "2.00", T0)))
                .isInstanceOf(TransactionConflictException.class);
        assertThat(store.rows).isEmpty();
    }

    private static List<Transaction> burst(int size) {
        List<Transaction> burst = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            burst.add(tx("burst-" + i, "acct-1", "500.00", "electronics", "US", "dev-a", T0.plusSeconds(60L * i)));
        }
        return burst;
    }

    @Test
    void aReplayThatFailsHalfWayLeavesTheFeaturesAsTheyWere() {
        InMemoryFeatureStore features = new InMemoryFeatureStore();
        List<Transaction> burst = burst(8);
        burst.forEach(features::snapshotAndRecord);
        Transaction probe = tx("probe", "acct-1", "500.00", T0.plusSeconds(600));
        FeatureSnapshot before = features.snapshot(probe);
        store.history = consumer -> {
            consumer.accept(burst.getFirst());
            throw new IllegalStateException("connection lost");
        };

        assertThatThrownBy(() -> new ReplayService(store, features).replay()).hasMessage("connection lost");

        assertThat(before.count1h()).isEqualTo(8);
        assertThat(features.snapshot(probe)).isEqualTo(before);
    }

    @Test
    void aTransactionScoredDuringAReplaySeesTheFullHistoryAndCountsOnce() {
        InMemoryFeatureStore features = new InMemoryFeatureStore();
        DecisionService service = withTheRealModel(features);
        List<Transaction> burst = burst(9);
        burst.subList(0, 8).forEach(features::snapshotAndRecord);
        Decision[] during = new Decision[1];
        store.history = consumer -> {
            during[0] = service.score(burst.getLast()).response().decision();
            burst.forEach(consumer);
        };

        ReplayService.ReplayResult result = new ReplayService(store, features).replay();

        assertThat(during[0]).isEqualTo(Decision.DECLINE);
        assertThat(result.eventsReplayed()).isEqualTo(9);
        assertThat(features.describe("acct-1")).get().extracting(v -> v.transactionsRetained()).isEqualTo(9);
    }
}
