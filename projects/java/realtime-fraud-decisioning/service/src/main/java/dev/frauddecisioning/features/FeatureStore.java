package dev.frauddecisioning.features;

import dev.frauddecisioning.decision.Transaction;
import java.time.Duration;
import java.util.Optional;

/**
 * Online feature store. Implementations keep per account velocity state and the last device and
 * country, and must be rebuildable from the decision event log.
 *
 * @author Animesh Kumar Dubey
 */
public interface FeatureStore {

    Duration SHORT_WINDOW = Duration.ofHours(1);
    Duration LONG_WINDOW = Duration.ofHours(24);

    /** Features for {@code tx} from history before it, without recording it. */
    FeatureSnapshot snapshot(Transaction tx);

    /** Adds {@code tx} to the account's history. */
    void record(Transaction tx);

    /**
     * Snapshot then record in one step. Implementations should make this atomic per account so two
     * concurrent transactions of one account each see the other at most once.
     */
    default FeatureSnapshot snapshotAndRecord(Transaction tx) {
        FeatureSnapshot snapshot = snapshot(tx);
        record(tx);
        return snapshot;
    }

    Optional<AccountView> describe(String accountId);

    /** Drops all state. Used before a replay. */
    void clear();

    long accountCount();
}
