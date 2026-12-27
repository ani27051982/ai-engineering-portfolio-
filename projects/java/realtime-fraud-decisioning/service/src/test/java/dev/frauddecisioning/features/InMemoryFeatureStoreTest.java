package dev.frauddecisioning.features;

import static dev.frauddecisioning.TestData.T0;
import static dev.frauddecisioning.TestData.tx;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;

/**
 * Tests for the in-memory feature store: time windows, device and country
 * changes, isolation and pruning.
 *
 * @author Animesh Kumar Dubey
 */
class InMemoryFeatureStoreTest extends FeatureStoreContract {

    /** In memory each replica has its own state, so "the other replica" is the same store. */
    private InMemoryFeatureStore shared;

    @Override
    protected FeatureStore replica(Clock clock) {
        shared = shared == null ? new InMemoryFeatureStore(clock) : shared;
        return shared;
    }

    private final InMemoryFeatureStore store = new InMemoryFeatureStore();

    @Test
    void firstTransactionOfAnAccountHasNoHistory() {
        FeatureSnapshot s = store.snapshotAndRecord(tx("t1", "a1", "10.00", T0));
        assertThat(s).isEqualTo(FeatureSnapshot.empty());
    }

    @Test
    void countsAndSumsPriorTransactionsInEventTimeWindows() {
        store.record(tx("old", "a1", "1000.00", T0.minus(Duration.ofHours(25))));
        store.record(tx("t1", "a1", "100.00", T0.minus(Duration.ofHours(2))));
        store.record(tx("t2", "a1", "20.00", T0.minus(Duration.ofMinutes(30))));
        store.record(tx("t3", "a1", "5.00", T0.minus(Duration.ofMinutes(10))));

        FeatureSnapshot s = store.snapshot(tx("now", "a1", "50.00", T0));

        assertThat(s.count1h()).isEqualTo(2);
        assertThat(s.sum1h()).isEqualTo(25.0);
        assertThat(s.count24h()).isEqualTo(3);
        assertThat(s.sum24h()).isEqualTo(125.0);
        assertThat(s.firstSeen()).isFalse();
    }

    @Test
    void flagsDeviceChangeAndCountryMismatchAgainstTheLastTransaction() {
        store.record(tx("t1", "a1", "10.00", "grocery", "US", "dev-a", T0));

        FeatureSnapshot same = store.snapshot(tx("t2", "a1", "10.00", "grocery", "US", "dev-a", T0.plusSeconds(60)));
        FeatureSnapshot moved = store.snapshot(tx("t3", "a1", "10.00", "grocery", "GB", "dev-b", T0.plusSeconds(60)));

        assertThat(same.deviceChange()).isFalse();
        assertThat(same.countryMismatch()).isFalse();
        assertThat(moved.deviceChange()).isTrue();
        assertThat(moved.countryMismatch()).isTrue();
    }

    @Test
    void accountsAreIsolated() {
        store.record(tx("t1", "a1", "10.00", T0));
        assertThat(store.snapshot(tx("t2", "a2", "10.00", T0.plusSeconds(1))).firstSeen()).isTrue();
        assertThat(store.accountCount()).isEqualTo(1);
    }

    @Test
    void prunesEntriesOlderThanTheLongWindow() {
        store.record(tx("t1", "a1", "10.00", T0));
        store.record(tx("t2", "a1", "10.00", T0.plus(Duration.ofHours(30))));
        assertThat(store.describe("a1")).get().extracting(AccountView::transactionsRetained).isEqualTo(1);
    }

    @Test
    void theSnapshotKeptForRetriesExpires() {
        Instant[] now = {T0};
        InMemoryFeatureStore moving = new InMemoryFeatureStore(new Clock() {
            @Override
            public Instant instant() {
                return now[0];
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
        moving.snapshotAndRecord(tx("t1", "a1", "10.00", T0));
        now[0] = T0.plus(FeatureStore.SNAPSHOT_TTL).minusSeconds(1);
        moving.snapshotAndRecord(tx("t2", "a2", "10.00", T0));
        assertThat(moving.snapshotsKept()).isEqualTo(2);

        now[0] = T0.plus(FeatureStore.SNAPSHOT_TTL);
        moving.snapshotAndRecord(tx("t3", "a3", "10.00", T0));

        assertThat(moving.snapshotsKept()).as("t1 is dropped, t2 and t3 are kept").isEqualTo(2);
        // Expired means expired for a retry too: other details are no conflict any more.
        assertThat(moving.snapshotAndRecord(tx("t1", "a1", "11.00", T0)).count1h()).isEqualTo(1);
    }
}
