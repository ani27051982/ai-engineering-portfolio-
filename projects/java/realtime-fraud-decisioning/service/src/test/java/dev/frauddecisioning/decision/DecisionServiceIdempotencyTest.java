package dev.frauddecisioning.decision;

import static dev.frauddecisioning.TestData.T0;
import static dev.frauddecisioning.TestData.rules;
import static dev.frauddecisioning.TestData.tx;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.frauddecisioning.events.DecisionEvent;
import dev.frauddecisioning.features.InMemoryFeatureStore;
import dev.frauddecisioning.idempotency.IdempotencyGuard;
import dev.frauddecisioning.model.ModelResult;
import dev.frauddecisioning.review.ReviewCase;
import dev.frauddecisioning.rules.RulesEngine;
import dev.frauddecisioning.stats.DecisionStats;
import dev.frauddecisioning.store.DecisionStore;
import java.time.Duration;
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

/** The guard and durable store paths of DecisionService, with fakes in place of Redis and Postgres.
 *
 * @author Animesh Kumar Dubey
 */
class DecisionServiceIdempotencyTest {

    /** A durable store fake: a map plus an optional "another replica already wrote this" answer. */
    static final class FakeDurableStore implements DecisionStore {
        final Map<String, ScoreResponse> rows = new ConcurrentHashMap<>();
        ScoreResponse winnerOnInsert;
        RuntimeException failOnInsert;
        int lookups;

        @Override
        public boolean durable() {
            return true;
        }

        @Override
        public Optional<ScoreResponse> findDecision(String transactionId) {
            lookups++;
            return Optional.ofNullable(rows.get(transactionId));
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
            return Optional.empty();
        }

        @Override
        public ReviewCase resolveReview(String transactionId, Decision outcome, String note) {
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
}
