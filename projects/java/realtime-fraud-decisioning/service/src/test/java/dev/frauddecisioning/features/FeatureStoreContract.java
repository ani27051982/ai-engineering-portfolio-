package dev.frauddecisioning.features;

import static dev.frauddecisioning.TestData.T0;
import static dev.frauddecisioning.TestData.tx;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.frauddecisioning.decision.Transaction;
import dev.frauddecisioning.decision.TransactionConflictException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;

/**
 * What the decision pipeline relies on, run against both feature stores: retries, duplicates, future timestamps and
 * recording beside live traffic. The clock stands at T0 plus one day unless a test moves it.
 *
 * @author Animesh Kumar Dubey
 */
public abstract class FeatureStoreContract {

    protected static final Clock CLOCK = Clock.fixed(T0.plus(Duration.ofDays(1)), java.time.ZoneOffset.UTC);

    /** An empty store for the first call of a test; a second call returns another replica's view of the same data. */
    protected abstract FeatureStore replica(Clock clock);

    @Test
    void aRetryGetsTheFeaturesOfItsFirstAttemptAndIsCountedOnce() {
        FeatureStore store = replica(CLOCK);
        store.snapshotAndRecord(tx("c-1", "acct", "42.50", "grocery", "US", "dev-a", T0));
        Transaction risky = tx("c-2", "acct", "899.00", "electronics", "GB", "dev-b", T0.plus(Duration.ofHours(1)));

        FeatureSnapshot first = store.snapshotAndRecord(risky);
        store.snapshotAndRecord(tx("c-3", "acct", "5.00", "grocery", "FR", "dev-c", T0.plus(Duration.ofHours(1))));
        FeatureSnapshot retry = store.snapshotAndRecord(risky);

        assertThat(first).isEqualTo(new FeatureSnapshot(0, 0.0, 1, 42.5, true, true, false));
        assertThat(retry).isEqualTo(first);
        assertThat(store.describe("acct")).get().satisfies(view -> {
            assertThat(view.transactionsRetained()).isEqualTo(3);
            assertThat(view.lastDeviceId()).as("the retry is not a newer event").isEqualTo("dev-c");
        });
    }

    @Test
    void concurrentAttemptsAtOneIdOnTwoReplicasGetTheSameFeatures() throws Exception {
        List<FeatureStore> replicas = new ArrayList<>(List.of(replica(CLOCK)));
        replicas.add(replica(CLOCK));
        replicas.getFirst().record(tx("c-0", "acct", "10.00", T0));
        CountDownLatch start = new CountDownLatch(1);
        Set<FeatureSnapshot> snapshots = new HashSet<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(16)) {
            for (int round = 0; round < 20; round++) {
                Transaction same = tx("c-dup-" + round, "acct", "20.00", "grocery", "GB", "dev-" + round,
                        T0.plusSeconds(round + 1));
                List<Future<FeatureSnapshot>> attempts = new ArrayList<>();
                for (int i = 0; i < 16; i++) {
                    FeatureStore store = replicas.get(i % 2);
                    attempts.add(pool.submit(() -> {
                        start.await();
                        return store.snapshotAndRecord(same);
                    }));
                }
                start.countDown();
                snapshots.clear();
                for (Future<FeatureSnapshot> attempt : attempts) {
                    snapshots.add(attempt.get());
                }
                assertThat(snapshots).hasSize(1);
                assertThat(snapshots.iterator().next().count1h()).isEqualTo(round + 1);
            }
        }
        assertThat(replicas.getFirst().describe("acct")).get().extracting(AccountView::transactionsRetained)
                .isEqualTo(21);
    }

    @Test
    void anIdUsedForOtherDetailsIsAConflictAndRecordsNothing() {
        FeatureStore store = replica(CLOCK);
        store.snapshotAndRecord(tx("c-1", "acct", "1.00", T0));

        assertThatThrownBy(() -> store.snapshotAndRecord(tx("c-1", "acct", "9000.00", T0)))
                .isInstanceOf(TransactionConflictException.class).hasMessageContaining("c-1");
        assertThatThrownBy(() -> store.snapshotAndRecord(tx("c-1", "acct-other", "1.00", T0)))
                .isInstanceOf(TransactionConflictException.class);

        assertThat(store.snapshotAndRecord(tx("c-1", "acct", "1.0", T0)).firstSeen()).as("same amount").isTrue();
        assertThat(store.describe("acct")).get().extracting(AccountView::amountRetained).isEqualTo(1.0);
        assertThat(store.describe("acct-other")).isEmpty();
        assertThat(store.accountCount()).isEqualTo(1);
    }

    @Test
    void aTimestampInTheFutureDoesNotEmptyTheWindows() {
        FeatureStore store = replica(CLOCK);
        store.record(tx("c-future", "acct", "1.00", T0.plus(Duration.ofDays(3 * 365))));
        store.snapshotAndRecord(tx("c-1", "acct", "500.00", T0));

        FeatureSnapshot second = store.snapshotAndRecord(tx("c-2", "acct", "500.00", T0.plusSeconds(60)));

        assertThat(second.count1h()).isEqualTo(1);
        assertThat(second.sum1h()).isEqualTo(500.0);
    }

    @Test
    void recordingTheHistoryAgainChangesNothingWhateverTheOrder() {
        FeatureStore store = replica(CLOCK);
        List<Transaction> history = List.of(
                tx("c-1", "acct", "10.5", "grocery", "US", "dev-a", T0),
                tx("c-2", "acct", "20.00", "grocery", "GB", "dev-b", T0.plusSeconds(60)),
                tx("c-3", "acct", "30.00", "grocery", "FR", "dev-c", T0.minusSeconds(60)));
        history.forEach(store::snapshotAndRecord);
        AccountView before = store.describe("acct").orElseThrow();
        assertThat(before.transactionsRetained()).isEqualTo(3);

        store.record(tx("c-1", "acct", "10.50", "grocery", "US", "dev-a", T0));
        history.reversed().forEach(store::record);

        assertThat(store.describe("acct")).contains(before);
        assertThat(before.lastDeviceId()).isEqualTo("dev-b");
    }
}
