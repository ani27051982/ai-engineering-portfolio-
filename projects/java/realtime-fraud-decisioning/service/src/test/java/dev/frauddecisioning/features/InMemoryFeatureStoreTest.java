package dev.frauddecisioning.features;

import static dev.frauddecisioning.TestData.T0;
import static dev.frauddecisioning.TestData.tx;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;

/**
 * Tests for the in-memory feature store: time windows, device and country
 * changes, isolation and pruning.
 *
 * @author Animesh Kumar Dubey
 */
class InMemoryFeatureStoreTest {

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
}
