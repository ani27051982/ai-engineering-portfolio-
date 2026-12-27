package dev.frauddecisioning.features;

import dev.frauddecisioning.decision.Transaction;
import java.time.Duration;
import java.util.Optional;

/**
 * Online feature store. Implementations keep per account velocity state and the last device and
 * country, and must be rebuildable from the decision event log.
 *
 * <p>Recording is idempotent per transaction id, whatever the order: a transaction that is already in the account's
 * history changes nothing. That is what lets a replay run beside live scoring, also on several replicas at once.
 *
 * @author Animesh Kumar Dubey
 */
public interface FeatureStore {

    Duration SHORT_WINDOW = Duration.ofHours(1);
    Duration LONG_WINDOW = Duration.ofHours(24);

    /** How long the features given to a transaction id are kept for a retry of it. */
    Duration SNAPSHOT_TTL = Duration.ofHours(24);
    /** A timestamp further ahead of the clock than this is refused; recorded, it would push all others out. */
    Duration MAX_CLOCK_SKEW = Duration.ofMinutes(5);

    /** Features for {@code tx} from history before it, without recording it. */
    FeatureSnapshot snapshot(Transaction tx);

    /** Adds {@code tx} to the account's history, unless it is there already or its timestamp is in the future. */
    void record(Transaction tx);

    /**
     * Snapshot then record in one step, atomic per account, so two concurrent transactions of one account each see
     * the other at most once. A repeated call for the same transaction (a retry after a failed write, a duplicate on
     * another replica) returns the features of the first call for {@link #SNAPSHOT_TTL} and records nothing twice.
     *
     * @throws dev.frauddecisioning.decision.TransactionConflictException the id was used for other details before
     */
    FeatureSnapshot snapshotAndRecord(Transaction tx);

    Optional<AccountView> describe(String accountId);

    /** Drops all state. Not part of a replay: live scoring would see every account as new. */
    void clear();

    long accountCount();
}
